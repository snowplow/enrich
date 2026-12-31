/*
 * Copyright (c) 2012-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.core

import cats.effect.{Async, Sync}
import cats.implicits._
import io.circe.{Decoder, Json, JsonObject}
import io.circe.literal._
import io.circe.generic.extras.semiauto._
import io.circe.generic.extras.Configuration
import org.http4s.client.{Client => Http4sClient}
import org.http4s.{BasicCredentials, EntityDecoder, EntityEncoder, Headers, MediaType, Method, Request}
import org.http4s.headers.{Authorization, `Content-Type`}
import org.http4s.circe._
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger
import retry.syntax.all._
import retry.RetryPolicies

import com.snowplowanalytics.iglu.core.{SchemaCriterion, SchemaKey, SchemaVer, SelfDescribingData}

import com.snowplowanalytics.snowplow.enrich.common.outputs.EnrichedEvent

object Identity {

  private implicit val snakeCaseConfig: Configuration = Configuration.default.withSnakeCaseMemberNames

  trait Api[F[_]] {
    def concurrency: Int
    def addIdentityContexts(events: List[EnrichedEvent]): F[Unit]
  }

  case class EventIdentifiers(
    eventId: String,
    derivedTimestamp: Option[String],
    identifiers: Map[String, String]
  )

  // Corresponds to BatchIdentity in identity API
  case class Identity(
    createdAt: String,
    eventId: String,
    snowplowId: String,
    decisionReasons: Option[Json] = None,
    merged: Option[Json] = None
  )

  private implicit def unsafeLogger[F[_]: Sync]: Logger[F] =
    Slf4jLogger.getLogger[F]

  def build[F[_]: Async](config: Config.Identity, httpClient: Http4sClient[F]): F[Api[F]] = {
    val retryPolicy = RetryPolicies.fullJitter[F](config.retries.delay).join(RetryPolicies.limitRetries(config.retries.attempts - 1))

    CircuitBreaker.create[F](config.circuitBreaker).map { circuitBreaker =>
      new Api[F] {
        private def post(events: List[EventIdentifiers]): F[List[Identity]] = {
          val request = Request[F](
            method = Method.POST,
            uri = config.endpoint / "identities" / "batch",
            headers = Headers(
              Authorization(BasicCredentials(config.username, config.password))
            )
          ).withEntity(events)

          httpClient
            .expect[List[Identity]](request)
            .retryingOnAllErrors(
              policy = retryPolicy,
              onError = (exception, retryDetails) =>
                Logger[F]
                  .error(exception)(s"Error calling Identity API (${retryDetails.retriesSoFar} retries)")
            )
        }

        override def concurrency: Int =
          (Runtime.getRuntime.availableProcessors * config.concurrencyFactor)
            .setScale(0, BigDecimal.RoundingMode.UP)
            .toInt

        override def addIdentityContexts(events: List[EnrichedEvent]): F[Unit] =
          for {
            filtered <- Sync[F].delay(filter(events, config.filters))
            eventsIdentifiers <- Sync[F].delay(filtered.flatMap(extractEventIdentifiers(_, config.identifiers)))
            _ <- if (eventsIdentifiers.nonEmpty)
                   circuitBreaker.protect(post(eventsIdentifiers)).flatMap {
                     case Some(identities) =>
                       Sync[F].delay(merge(events, identities)).flatMap(merged => droppedWarning(merged).traverse_(Logger[F].warn(_)))
                     case None =>
                       Logger[F].warn(
                         s"Identity enrichment skipped for ${eventsIdentifiers.size} events: " +
                           "the identity API call failed or the circuit breaker is open"
                       )
                   }
                 else Sync[F].unit
          } yield ()
      }
    }
  }

  private def filter(
    events: List[EnrichedEvent],
    maybeFilters: Option[Config.Identity.Filtering.Filters]
  ): List[EnrichedEvent] = {
    val resolvable = events.filterNot(isPipelineEvent)
    maybeFilters.fold(resolvable)(filters => resolvable.filter(shouldKeepEvent(_, filters)))
  }

  // Pipeline events are sent by Snowplow components about the pipeline itself, not about a user.
  // They are never resolved, whatever the configured filters say.
  private def isPipelineEvent(event: EnrichedEvent): Boolean =
    event.event_vendor === pipelineEventVendor && pipelineEventNames.contains(event.event_name)

  private def shouldKeepEvent(
    event: EnrichedEvent,
    filters: Config.Identity.Filtering.Filters
  ): Boolean = {
    val matches = filters.rules.map(eventMatchesRule(event, _))
    filters.logic match {
      case Config.Identity.Filtering.Logic.All => matches.forall(_ === true)
      case Config.Identity.Filtering.Logic.Any => matches.exists(_ === true)
    }
  }

  private def eventMatchesRule(event: EnrichedEvent, rule: Config.Identity.Filtering.Rule): Boolean =
    getFieldValue(event, rule.field) match {
      case Some(value) =>
        rule.operator match {
          case Config.Identity.Filtering.Operator.In => rule.values.contains(value)
          case Config.Identity.Filtering.Operator.NotIn => !rule.values.contains(value)
        }
      case None =>
        false // Missing values don't match any rule
    }

  private def getFieldValue(
    event: EnrichedEvent,
    field: Config.Identity.Identifier.Field
  ): Option[String] =
    field match {
      case Config.Identity.Identifier.Atomic(field) =>
        Option(field.get(event)).map(_.toString)
      case Config.Identity.Identifier.Event(vendor, name, major, path) =>
        val criterion = SchemaCriterion(vendor, name, "jsonschema", major)
        event.unstruct_event
          .filter(data => criterion.matches(data.schema))
          .flatMap(data => path.circeQuery(data.data).headOption.flatMap(_.asString))
      case Config.Identity.Identifier.Entity(vendor, name, major, index, path) =>
        val criterion = SchemaCriterion(vendor, name, "jsonschema", major)
        (event.contexts ++ event.derived_contexts)
          .filter(entity => criterion.matches(entity.schema))
          .lift(index.getOrElse(0))
          .flatMap(entity => path.circeQuery(entity.data).headOption.flatMap(_.asString))
    }

  private def extractEventIdentifiers(
    event: EnrichedEvent,
    fields: List[Config.Identity.Identifier]
  ): Option[EventIdentifiers] = {
    val values = fields.flatMap { identifier =>
      getFieldValue(event, identifier.field).map(identifier.name -> _)
    }.toMap

    if (values.nonEmpty)
      Some(
        EventIdentifiers(
          event.event_id,
          Option(event.derived_tstamp),
          values
        )
      )
    else
      None
  }

  private final case class Built(entity: SelfDescribingData[Json], reasons: Reasons)

  private[core] final case class Merged(attached: Int, dropped: List[String])

  private[core] def merge(events: List[EnrichedEvent], identities: List[Identity]): Merged = {
    val byEventId = identities.map { identity =>
      val base = json"""{
          "snowplow_id": ${identity.snowplowId},
          "created_at": ${identity.createdAt}
        }"""
      val reasons = Reasons.of(identity.decisionReasons)
      val withReasons = reasons match {
        case Reasons.Present(json) => base.mapObject(_.add("decision_reasons", json))
        case Reasons.Absent | Reasons.Malformed => base
      }
      val context = MergedIdentities.of(identity.merged).fold(withReasons)(json => withReasons.mapObject(_.add("merged", json)))
      identity.eventId -> Built(SelfDescribingData(identitySchemaKey, context), reasons)
    }.toMap

    val attached = events.flatMap { e =>
      byEventId.get(e.event_id).map { built =>
        e.derived_contexts = built.entity :: e.derived_contexts
        e.event_id -> built
      }
    }

    Merged(attached.size, attached.collect { case (eventId, Built(_, Reasons.Malformed)) => eventId })
  }

  private[core] def droppedWarning(merged: Merged): Option[String] =
    if (merged.dropped.isEmpty) None
    else {
      val ids = merged.dropped.distinct
      val shown = ids.take(10)
      val marker = if (shown.size < ids.size) s" (first ${shown.size} of ${ids.size})" else ""
      Some(
        s"Identity dropped decision_reasons from ${merged.dropped.size} of ${merged.attached} events given an identity entity, " +
          s"value was not an array of strings. Event ids$marker: ${shown.mkString(", ")}"
      )
    }

  private sealed trait Reasons
  private object Reasons {
    case object Absent extends Reasons
    final case class Present(json: Json) extends Reasons
    case object Malformed extends Reasons

    def of(raw: Option[Json]): Reasons =
      raw match {
        case None => Absent
        case Some(json) if json.isNull => Absent
        case Some(json) =>
          json.as[List[String]] match {
            case Right(Nil) => Absent
            case Right(_) => Present(json)
            case Left(_) => Malformed
          }
      }
  }

  private object MergedIdentities {
    def of(raw: Option[Json]): Option[Json] =
      raw
        .flatMap(_.as[List[JsonObject]].toOption)
        .filter(_.nonEmpty)
        .flatMap(_.traverse(mergedIdentity))
        .map(Json.fromValues)

    private def mergedIdentity(item: JsonObject): Option[Json] =
      (item("snowplow_id").flatMap(_.asString), item("created_at").flatMap(_.asString)).mapN { (snowplowId, createdAt) =>
        Json.obj("snowplow_id" -> Json.fromString(snowplowId), "created_at" -> Json.fromString(createdAt))
      }
  }

  private val identitySchemaKey: SchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "identity", "jsonschema", SchemaVer.Full(2, 0, 2))

  private val pipelineEventVendor = "com.snowplowanalytics.snowplow"

  private val pipelineEventNames = Set("identity_merge", "identity_correction")

  private val identityMediaType = new MediaType(
    mainType = "application",
    subType = "x.snowplow.v1+json",
    compressible = MediaType.Compressible,
    binary = MediaType.Binary
  )

  private implicit def eventsIdentifiersEncoder[F[_]]: EntityEncoder[F, List[EventIdentifiers]] = {
    implicit val eventIdentifiersEncoder: io.circe.Encoder[EventIdentifiers] = deriveConfiguredEncoder[EventIdentifiers]
    jsonEncoderOf[F, List[EventIdentifiers]]
      .withContentType(`Content-Type`(identityMediaType))
  }

  private implicit def entitiesDecoder[F[_]: Async]: EntityDecoder[F, List[Identity]] = {
    implicit val identityDecoder: Decoder[Identity] = deriveConfiguredDecoder[Identity]
    jsonOfWithMedia[F, List[Identity]](identityMediaType)
  }
}
