/*
 * Copyright (c) 2014-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.common.adapters.registry

import java.nio.charset.StandardCharsets
import java.util.{HashSet => JHashSet, Locale, UUID}

import scala.collection.mutable.ListBuffer

import cats.Monad
import cats.data.NonEmptyList
import cats.syntax.either._
import cats.syntax.option._
import cats.syntax.traverse._
import cats.effect.Clock

import io.circe._

import com.snowplowanalytics.iglu.client.IgluCirceClient
import com.snowplowanalytics.iglu.client.resolver.registries.RegistryLookup

import com.snowplowanalytics.snowplow.badrows.FailureDetails

import com.snowplowanalytics.snowplow.enrich.common.loaders.CollectorPayload
import com.snowplowanalytics.snowplow.enrich.common.utils.JsonUtils
import com.snowplowanalytics.snowplow.enrich.common.adapters._
import com.snowplowanalytics.snowplow.enrich.common.adapters.registry.Adapter.Adapted

/**
 * Transforms Vercel log drain payloads (NDJSON format, i.e. one JSON log entry per line) into page view events.
 * The expected endpoint is /com.vercel/v1.
 *
 * The drain must be configured with the NDJSON format: payloads with any other content type
 * (e.g. `application/json` from the JSON format) are rejected.
 *
 * Only request logs (entries with a `proxy` object) are turned into events.
 * Other entries (e.g. build logs) are skipped, and so are entries that do not pass the filters
 * configured via the collector URL query string:
 *  - `user_agents`: comma-separated list of case-insensitive substrings. When set, only requests
 *    whose user agent contains at least one of them are kept. E.g. `user_agents=claude,gptbot,perplexity`
 *    User agents longer than the `useragent` atomic field limit are never matched, so they are skipped
 *    when this filter is set. (Without the filter they are kept, and fail atomic field length validation.)
 *  - `exclude_paths`: comma-separated list of case-insensitive path patterns, matched against the whole
 *    URL path (without the query string). Requests whose path matches any of them are skipped.
 *    Each pattern can contain at most one `*`, which matches anything (including `/`), so a pattern is either
 *    an exact path (`/robots.txt`), a prefix (`/_next*`), a suffix (`*.png`) or both (`/assets*.map`).
 *    A pattern with more than one `*` fails the whole payload. E.g. `exclude_paths=*.png,*.css,/_next*`
 * Each filter can have at most 20 patterns of at most 64 characters each. Exceeding either fails the whole payload.
 * Skipped entries are dropped without a trace.
 *
 * Both filters use plain characters that do not need to be URL-encoded.
 *
 * The visitor IP address comes from the log entry rather than from the collector, so the collector cannot
 * strip it. Instead, if the drain is configured to send the `SP-Anonymous` header, the IP is not recorded here.
 *
 * The request time recorded by Vercel is used as `true_tstamp`, since it comes from a trusted server clock.
 * The event ID is derived from the Vercel `requestId`, so that enriching the same payload more than once
 * produces events with the same ID that can be deduplicated downstream.
 *
 * Everything in the request (querystring and body) is untrusted, so the filters are bounded in size
 * and matched without regexes, and no work is done on user agents that would fail validation anyway.
 *
 * @param useragentLimit the `useragent` atomic field limit
 */
case class VercelLogDrainAdapter(useragentLimit: Int) extends Adapter {

  import VercelLogDrainAdapter._

  override def toRawEvents[F[_]: Monad: Clock](
    payload: CollectorPayload,
    client: IgluCirceClient[F],
    registryLookup: RegistryLookup[F],
    maxJsonDepth: Int
  ): F[Adapted] = {
    val _ = (client, registryLookup) // to remove warnings
    val params = toMap(payload.querystring)
    val result = for {
      _ <- checkContentType(payload.contentType)
      bodyStr <- payload.bodyAsString
                   .toRight(
                     FailureDetails.AdapterFailure
                       .InputData("body", None, "empty body")
                   )
      entries <- parseNdjson(bodyStr, maxJsonDepth)
      filters <- Filters.fromQuerystring(params, useragentLimit)
    } yield toEvents(entries, payload, params, filters)

    Monad[F].pure(result.toValidated.leftMap(NonEmptyList.one))
  }

  /** Compares the media type only, ignoring case and parameters such as `charset` */
  private def checkContentType(contentType: Option[String]): Either[FailureDetails.AdapterFailure, Unit] =
    contentType match {
      case None =>
        FailureDetails.AdapterFailure
          .InputData("contentType", None, s"no content type: expected $ContentType")
          .asLeft
      case Some(ct) if ct.takeWhile(_ != ';').trim.equalsIgnoreCase(ContentType) =>
        ().asRight
      case Some(ct) =>
        FailureDetails.AdapterFailure
          .InputData("contentType", ct.some, s"expected $ContentType: make sure the Vercel drain uses the NDJSON format")
          .asLeft
    }

  /** Each non-blank line of the body is a JSON log entry. A line that is not valid JSON fails the whole payload. */
  private def parseNdjson(bodyStr: String, maxJsonDepth: Int): Either[FailureDetails.AdapterFailure, List[Json]] =
    bodyStr.linesIterator
      .filter(_.trim.nonEmpty)
      .toList
      .traverse { line =>
        JsonUtils
          .extractJson(line, maxJsonDepth)
          .leftMap(e => FailureDetails.AdapterFailure.NotJson("body", line.some, e))
      }

  private def toEvents(
    entries: List[Json],
    payload: CollectorPayload,
    params: Map[String, Option[String]],
    filters: Filters
  ): List[RawEvent] = {
    // `aid` lives on the collector URL (e.g. /com.vercel/v1?aid=my-site)
    // and is the same for every entry in the batch. Defaults to "vercel" when missing or blank.
    val aid = params.get("aid").flatten.map(_.trim).filter(_.nonEmpty).getOrElse(DefaultAppId)

    // Passed through so that downstream enrichments (e.g. PII pseudonymization) also see it
    val anonymousHeaders = payload.context.headers.filter(_.toLowerCase(Locale.ROOT).startsWith("sp-anonymous"))

    // A single request can produce several log entries (e.g. function logs), all sharing the same `requestId`.
    // We only keep the first one within the batch.
    // `requestId`s are attacker-controlled. Java's HashSet stays fast when many of them share a hash code
    // (crowded buckets become balanced trees for `Comparable` keys such as String), unlike Scala's immutable HashSet.
    val seen = new JHashSet[String]()
    val events = ListBuffer.empty[RawEvent]
    entries.foreach { entry =>
      RequestLog.fromJson(entry).foreach { log =>
        if (!log.requestId.exists(seen.contains) && filters.keep(log)) {
          log.requestId.foreach(seen.add)
          events += toEvent(log, payload, aid, anonymousHeaders)
        }
      }
    }

    events.toList
  }

  private def toEvent(
    log: RequestLog,
    payload: CollectorPayload,
    aid: String,
    anonymousHeaders: List[String]
  ): RawEvent = {
    val parameters: Map[String, Option[String]] = Map(
      "tv" -> Some(s"${payload.api.vendor}/${payload.api.version}"),
      "e" -> Some("pv"),
      "p" -> Some("srv"),
      "aid" -> Some(aid),
      "url" -> Some(log.url)
    ) ++
      log.referer.map(r => "refr" -> r.some) ++
      log.timestamp.map(ms => "ttm" -> ms.toString.some) ++
      log.requestId.map(id => "eid" -> eventId(id).some)

    val ipAddress = if (anonymousHeaders.isEmpty) log.clientIp else None

    RawEvent(
      api = payload.api,
      parameters = parameters,
      contentType = payload.contentType,
      source = payload.source,
      context = CollectorPayload.Context(payload.context.timestamp, ipAddress, log.userAgent, None, anonymousHeaders, None)
    )
  }
}

object VercelLogDrainAdapter {

  private val DefaultAppId = "vercel"

  private val ContentType = "application/x-ndjson"

  /** The maximum number of patterns in each filter */
  private[registry] val MaxPatterns = 20

  /** The maximum length of each filter pattern */
  private[registry] val MaxPatternLength = 64

  /** A name-based UUID, so that the same request always gets the same event ID */
  private[registry] def eventId(requestId: String): String =
    UUID.nameUUIDFromBytes(s"com.vercel/$requestId".getBytes(StandardCharsets.UTF_8)).toString

  /** The fields of a Vercel request log entry that we care about */
  private[registry] final case class RequestLog(
    requestId: Option[String],
    scheme: String,
    host: String,
    path: String,
    userAgent: Option[String],
    referer: Option[String],
    clientIp: Option[String],
    timestamp: Option[Long]
  ) {
    def url: String = s"$scheme://$host$path"

    /** The URL path without the query string */
    def pathOnly: String = path.takeWhile(_ != '?')
  }

  private[registry] object RequestLog {

    /**
     * Returns `None` if the entry is not a request log (no `proxy` object or missing host/path),
     * or if it is a background revalidation (`proxy.statusCode` of -1) rather than an actual request
     */
    def fromJson(entry: Json): Option[RequestLog] = {
      val c = entry.hcursor
      val proxy = c.downField("proxy")

      def string(cursor: ACursor, name: String): Option[String] =
        cursor.downField(name).as[String].toOption.map(_.trim).filter(s => s.nonEmpty && s != "-")

      // `userAgent` is documented as an array of strings, but we also accept a plain string
      val userAgent = proxy
        .downField("userAgent")
        .as[List[String]]
        .map(_.headOption)
        .orElse(proxy.downField("userAgent").as[String].map(_.some))
        .toOption
        .flatten
        .filter(_.nonEmpty)

      val isBackgroundRevalidation = proxy.downField("statusCode").as[Int].toOption.contains(-1)

      for {
        _ <- proxy.focus.flatMap(_.asObject)
        if !isBackgroundRevalidation
        host <- string(proxy, "host").orElse(string(c, "host"))
        path <- string(proxy, "path")
      } yield RequestLog(
        requestId = string(c, "requestId"),
        scheme = string(proxy, "scheme").getOrElse("https"),
        host = host,
        path = if (path.startsWith("/")) path else s"/$path",
        userAgent = userAgent,
        referer = string(proxy, "referer"),
        clientIp = string(proxy, "clientIp"),
        timestamp = proxy.downField("timestamp").as[Long].toOption.orElse(c.downField("timestamp").as[Long].toOption)
      )
    }
  }

  /**
   * @param userAgents lowercase user agent substrings
   * @param useragentLimit user agents longer than this are never matched
   */
  private[registry] final case class Filters(
    userAgents: List[String],
    excludePaths: List[PathPattern],
    useragentLimit: Int
  ) {
    def keep(log: RequestLog): Boolean =
      keepUserAgent(log) && (excludePaths.isEmpty || {
        val path = log.pathOnly.toLowerCase(Locale.ROOT)
        !excludePaths.exists(_.matches(path))
      })

    private def keepUserAgent(log: RequestLog): Boolean =
      userAgents.isEmpty || log.userAgent.exists { ua =>
        // An over-long user agent would fail atomic field length validation, so we don't spend any work on it
        ua.length <= useragentLimit && {
          val lower = ua.toLowerCase(Locale.ROOT)
          userAgents.exists(lower.contains)
        }
      }
  }

  private[registry] object Filters {
    def fromQuerystring(
      params: Map[String, Option[String]],
      useragentLimit: Int
    ): Either[FailureDetails.AdapterFailure, Filters] =
      for {
        userAgents <- patterns(params, "user_agents")
        excludePaths <- patterns(params, "exclude_paths").flatMap(_.traverse(PathPattern.parse))
      } yield Filters(userAgents.map(_.toLowerCase(Locale.ROOT)), excludePaths, useragentLimit)

    /** The comma-separated patterns of a filter, failing if there are too many or one of them is too long */
    private def patterns(params: Map[String, Option[String]], name: String): Either[FailureDetails.AdapterFailure, List[String]] = {
      val value = params.get(name).flatten
      val list = value.toList.flatMap(_.split(',').toList).map(_.trim).filter(_.nonEmpty)
      list.find(_.length > MaxPatternLength) match {
        case Some(tooLong) =>
          FailureDetails.AdapterFailure
            .InputData(name, tooLong.some, s"a pattern can be at most $MaxPatternLength characters long")
            .asLeft
        case None if list.length > MaxPatterns =>
          FailureDetails.AdapterFailure
            .InputData(name, value, s"there can be at most $MaxPatterns patterns, found ${list.length}")
            .asLeft
        case None =>
          list.asRight
      }
    }
  }

  /**
   * A lowercase path pattern with at most one `*`: an exact path when `suffix` is empty,
   * otherwise any path that starts with `prefix` and ends with `suffix`.
   * Deliberately not a regex, so that matching stays linear whatever the pattern.
   */
  private[registry] final case class PathPattern(prefix: String, suffix: Option[String]) {

    /** @param path lowercase path */
    def matches(path: String): Boolean =
      suffix match {
        case None => path == prefix
        // The length check stops the prefix and the suffix from overlapping: `/a*a` must not match `/a`
        case Some(s) => path.length >= prefix.length + s.length && path.startsWith(prefix) && path.endsWith(s)
      }
  }

  private[registry] object PathPattern {
    def parse(pattern: String): Either[FailureDetails.AdapterFailure, PathPattern] =
      pattern.toLowerCase(Locale.ROOT).split("\\*", -1) match {
        case Array(exact) => PathPattern(exact, None).asRight
        case Array(prefix, suffix) => PathPattern(prefix, suffix.some).asRight
        case _ =>
          FailureDetails.AdapterFailure
            .InputData("exclude_paths", pattern.some, "a path pattern can contain at most one *")
            .asLeft
      }
  }
}
