/*
 * Copyright (c) 2014-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.core

import java.util.{Base64, UUID}
import java.time.Instant
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration._

import org.specs2.Specification

import io.circe.parser

import cats.data.Validated
import cats.effect.IO

import fs2.{Chunk, Stream}

import cats.effect.testkit.TestControl

import cats.effect.testing.specs2.CatsEffect

import com.snowplowanalytics.snowplow.analytics.scalasdk.SnowplowEvent

import com.snowplowanalytics.iglu.core.{SchemaKey, SchemaVer}
import com.snowplowanalytics.iglu.client.IgluCirceClient

import com.snowplowanalytics.iglu.client.resolver.registries.{Registry, RegistryError, RegistryLookup}
import com.snowplowanalytics.iglu.core.SchemaList

import io.circe.Json

import com.snowplowanalytics.snowplow.streams.TokenedEvents
import com.snowplowanalytics.snowplow.streams.compression.DecompressionConfig

import com.snowplowanalytics.snowplow.enrich.common.enrichments.AtomicFields
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.EnrichmentConf
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.{IpLookupsEnrichment, JavascriptScriptEnrichment}
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.apirequest.ApiRequestEnrichment
import com.snowplowanalytics.snowplow.badrows.{BadRow, Payload, Processor}

import com.snowplowanalytics.snowplow.enrich.common.{FatalEnrichError, SpecHelpers}
import com.snowplowanalytics.snowplow.enrich.common.adapters.{AdapterRegistry, RawEvent}
import com.snowplowanalytics.snowplow.enrich.common.loaders.{CollectorPayload, ThriftLoader}
import com.snowplowanalytics.snowplow.enrich.common.utils.IgluUtils

import MockEnvironment._
import EventUtils._

class ProcessingSpec extends Specification with CatsEffect {
  import ProcessingSpec._

  def is = s2"""
  Enrich should:
    Process the events, update the metrics and checkpoint the input $e1
    Emit failed events and bad rows for invalid events $e2
    Emit bad rows for malformed events $e3
    Allow Javascript enrichment to drop events $e4
    Enrich with API enrichment $e5
    Crash if JS script is invalid and exitOnJsCompileError is true $e6
    Emit failed events and bad rows if JS script is invalid and exitOnJsCompileError is false $e7
    Refresh IP lookups assets $e8
    Crash with IgluSystemError when Iglu Server is unavailable during schema validation $e9
    Emit a generic_error bad row for an event that throws unexpectedly, and enrich the other events of its payload $e10
    Emit a generic_error bad row for a payload whose adapter throws before returning an F, and enrich its siblings $e11
    Crash with a FatalEnrichError raised while enriching one event of a payload $e12
    Mark app as unhealthy when sinking enriched events fails $e13
    Mark app as unhealthy when sinking failed events fails $e14
    Mark app as unhealthy when sinking bad rows fails $e15
    Checkpoint a payload whose adapter returns no events, between two good batches $e16
  """

  def e1 = {
    val eventId = UUID.randomUUID

    val input = GoodBatch(List.fill(2)(pageView(eventId)))

    val expectedEnriched =
      List.fill(2)(
        Enriched(
          expectedPageView(eventId),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount(expectedPageViewMetadataEntities, 2)
      Map(expectedPageViewMetadata -> entities)
    }

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(2),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched),
                             Action.AddedEnrichedCountMetric(2),
                             Action.AddedEnrichedBytesMetric(698),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                             Action.Checkpointed(List(token))
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e2 = {
    val eventId = UUID.randomUUID

    val input = GoodBatch(List(invalidAddToCart(eventId)))

    val expectedFailed =
      List(
        Failed(
          expectedFailedSV(eventId),
          None,
          Map.empty
        )
      )

    val expectedBad =
      List(
        Bad(
          expectedBadSV(eventId),
          None,
          Map.empty
        )
      )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beOneOf(
                           sinkActionsPermutations(
                             Vector(
                               Action.AddedRawCountMetric(1),
                               Action.SentToFailed(expectedFailed),
                               Action.AddedFailedCountMetric(1),
                               Action.SentToBad(expectedBad),
                               Action.AddedBadCountMetric(1),
                               Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                               Action.Checkpointed(List(token))
                             ),
                             1,
                             5
                           ): _*
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e3 = {
    val input = BadBatch(Chunk("nonsense", "nonsense2"))

    val expectedBad =
      List(
        Bad(
          expectedBadCPF("bm9uc2Vuc2U="),
          None,
          Map.empty
        ),
        Bad(
          expectedBadCPF("bm9uc2Vuc2Uy"),
          None,
          Map.empty
        )
      )

    val io =
      for {
        token <- IO.unique
        inputStream = mkBadStream((input, token))
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(2),
                             Action.SentToBad(expectedBad),
                             Action.AddedBadCountMetric(2),
                             Action.Checkpointed(List(token))
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e4 = {
    val eventId = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId), pageView(eventId, appID = "drop")))

    val expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount(expectedPageViewMetadataEntities, 1)
      Map(expectedPageViewMetadata -> entities)
    }

    val script = """
      function process(event, params) {
        if(event.app_id == "drop") {
          event.drop();
        } else {
          return [ ];
        }
      }""".getBytes(UTF_8)
    val config = parser
      .parse(s"""{
      "parameters": {
        "script": "${Base64.getEncoder.encodeToString(script)}"
      }
    }""")
      .toOption
      .get
    val schemaKey = SchemaKey(
      "com.snowplowanalytics.snowplow",
      "javascript_script_config",
      "jsonschema",
      SchemaVer.Full(1, 0, 0)
    )
    val jsEnrichConf =
      JavascriptScriptEnrichment.parse(config, schemaKey).toOption.get

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, List(jsEnrichConf)) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(2),
                             Action.AddedDroppedCountMetric(1),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(349),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                             Action.Checkpointed(List(token))
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e5 = {
    val eventId = UUID.randomUUID

    val quantity = 2

    val input = GoodBatch(List(pageView(eventId, tiQuantity = Some(quantity))))

    val expectedContext = addToCartSDD(quantity)

    def expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId).copy(
            ti_quantity = Some(quantity),
            derived_contexts = SnowplowEvent.Contexts(List(expectedContext))
          ),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount((expectedPageViewMetadataEntities + expectedContext.schema), 1)
      Map(expectedPageViewMetadata -> entities)
    }

    val apiRequestConf = ApiRequestEnrichment
      .parse(
        parser
          .parse(s"""
        {
          "vendor": "com.snowplowanalytics.snowplow.enrichments",
          "name": "api_request_enrichment_config",
          "enabled": true,
          "parameters": {
            "inputs": [
            {
              "key": "quantity",
              "pojo": {
                "field": "ti_quantity"
              }
            }
            ],
            "api": {
              "http": {
                "method": "GET",
                "uri": "${MockEnvironment.mockHttpServerUri}/enrichment/api/{{quantity}}?format=json",
                "timeout": 2000,
                "authentication": {}
              }
            },
            "outputs": [
            {
              "schema": "iglu:com.snowplowanalytics.snowplow/add_to_cart/jsonschema/1-0-0",
              "json": {
                "jsonPath": "$$.record"
              }
            }
            ],
            "cache": {
              "size": 3000,
              "ttl": 60
            },
            "ignoreOnError": false 
          }
        }""")
          .toOption
          .get,
        SchemaKey(
          "com.snowplowanalytics.snowplow.enrichments",
          "api_request_enrichment_config",
          "jsonschema",
          SchemaVer.Full(1, 0, 2)
        ),
        false
      )
      .toOption
      .get

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, List(apiRequestConf)) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(1),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(548),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                             Action.Checkpointed(List(token))
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e6 = {
    val script = """
      function process(event, params) {
          return [ ;
        }
      }""".getBytes(UTF_8)
    val config = parser
      .parse(s"""{
      "parameters": {
        "script": "${Base64.getEncoder.encodeToString(script)}"
      }
    }""")
      .toOption
      .get
    val schemaKey = SchemaKey(
      "com.snowplowanalytics.snowplow",
      "javascript_script_config",
      "jsonschema",
      SchemaVer.Full(1, 0, 0)
    )
    val jsEnrichConf =
      JavascriptScriptEnrichment.parse(config, schemaKey).toOption.get

    val io = runTest(etlTstamp, Stream.empty, List(jsEnrichConf), exitOnJsCompileError = true) {
      case control => Processing.stream(control.environment).compile.drain
    }.attempt.map {
      case Left(err) if err.getMessage.contains("Can't build enrichments registry: Error compiling JavaScript function") => ok
      case Left(_) => ko("Environment crashed with unexpected error")
      case Right(_) => ko("Environment didn't crash")
    }

    TestControl.executeEmbed(io)
  }

  def e7 = {
    val eventId = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId)))

    val expectedFailed =
      List(
        Failed(
          expectedFailedJavascript(eventId),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedBad =
      List(
        Bad(
          expectedBadJavascript(eventId),
          None,
          Map.empty
        )
      )

    val script = """
      function process(event, params) {
          return [ ;
        }
      }""".getBytes(UTF_8)
    val config = parser
      .parse(s"""{
      "parameters": {
        "script": "${Base64.getEncoder.encodeToString(script)}"
      }
    }""")
      .toOption
      .get
    val schemaKey = SchemaKey(
      "com.snowplowanalytics.snowplow",
      "javascript_script_config",
      "jsonschema",
      SchemaVer.Full(1, 0, 0)
    )
    val jsEnrichConf =
      JavascriptScriptEnrichment.parse(config, schemaKey).toOption.get

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, List(jsEnrichConf), exitOnJsCompileError = false) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beOneOf(
                           sinkActionsPermutations(
                             Vector(
                               Action.AddedRawCountMetric(1),
                               Action.SentToFailed(expectedFailed),
                               Action.AddedFailedCountMetric(1),
                               Action.SentToBad(expectedBad),
                               Action.AddedBadCountMetric(1),
                               Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                               Action.Checkpointed(List(token))
                             ),
                             1,
                             5
                           ): _*
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e8 = {
    val eventId = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId)))

    def expectedEnriched(etlTstamp: Instant, city: String) =
      List(
        Enriched(
          expectedPageView(eventId).copy(
            etl_tstamp = Some(etlTstamp),
            geo_country = Some("CN"),
            geo_region = Some("22"),
            geo_city = Some(city),
            geo_latitude = Some(43.88),
            geo_longitude = Some(125.3228),
            geo_region_name = Some("Jilin Sheng"),
            geo_timezone = Some("Asia/Harbin"),
            derived_contexts = SnowplowEvent.Contexts(Nil)
          ),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = Map(
      Metadata.MetadataEvent(None, Some("test_app"), None, None, None, None, false, true) -> Metadata.EntitiesAndCount(Set(), 1)
    )

    val ipLookupsConf = IpLookupsEnrichment
      .parse(
        parser
          .parse(s"""
        {
          "name": "ip_lookups",
          "vendor": "com.snowplowanalytics.snowplow",
          "enabled": true,
          "parameters": {
            "geo": {
              "database": "GeoIP2-City.mmdb",
              "uri": "${MockEnvironment.mockHttpServerUri}/maxmind"
            }
          }
        }""")
          .toOption
          .get,
        SchemaKey(
          "com.snowplowanalytics.snowplow",
          "ip_lookups",
          "jsonschema",
          SchemaVer.Full(2, 0, 1)
        ),
        false
      )
      .toOption
      .get

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        inputStream = mkGoodStream((input, token1), (input, token2)).spaced(4.seconds)
        assertion <- runTest(Instant.EPOCH, inputStream, List(ipLookupsConf)) {
                       case control =>
                         val environment = control.environment.copy(identity = None)
                         for {
                           _ <- Processing.stream(environment).compile.drain
                           state <- control.state.get
                           etlTstamps = state.collect { case Action.SentToEnriched(List(enriched)) => enriched.event.etl_tstamp.get }
                           etlLatencies = state.collect { case Action.SetE2ELatencyMetric(latency) => latency }
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(1),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched(etlTstamps.head, "Fuyu")),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(392),
                             Action.SetE2ELatencyMetric(Duration(etlLatencies.head.toMicros, MICROSECONDS)),
                             Action.Checkpointed(List(token1)),
                             Action.AddedRawCountMetric(1),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched(etlTstamps.last, "Changchun")),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(397),
                             Action.SetE2ELatencyMetric(Duration(etlLatencies.last.toMicros, MICROSECONDS)),
                             Action.Checkpointed(List(token2))
                           )
                         )
                     }
      } yield assertion

    // Can't get executed with TestControl because of Async.evalOn in IP lookups enrichment
    io
  }

  def e9 = {
    // Test: Verify that IgluSystemError bubbles up when Iglu Server is unavailable
    // This ensures the application crashes rather than creating bad rows for infrastructure issues
    val eventId = UUID.randomUUID

    // Use an event with an unstruct event that requires schema validation
    val input = GoodBatch(List(invalidAddToCart(eventId)))

    // Create a RegistryLookup that simulates server unavailability by returning RepoFailure
    val failingRegistryLookup: RegistryLookup[IO] = new RegistryLookup[IO] {
      def lookup(registry: Registry, schemaKey: SchemaKey): IO[Either[RegistryError, Json]] =
        IO.pure(Left(RegistryError.RepoFailure("Simulated Iglu Server unavailability")))

      def list(
        registry: Registry,
        vendor: String,
        name: String,
        model: Int
      ): IO[Either[RegistryError, SchemaList]] =
        IO.pure(Left(RegistryError.RepoFailure("Simulated Iglu Server unavailability")))
    }

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        result <- runTest(etlTstamp, inputStream, registryLookup = failingRegistryLookup)(control =>
                    Processing.stream(control.environment).compile.drain
                  ).attempt
      } yield result must beLeft(haveClass[IgluUtils.IgluSystemError])

    TestControl.executeEmbed(io)
  }

  def e10 = {
    val goodEventId = UUID.randomUUID
    val siblingEventIds = List.fill(2)(UUID.randomUUID)
    val throwingEventId = UUID.randomUUID

    val throwingEventParams = Map(
      "e" -> "ue",
      "eid" -> throwingEventId.toString,
      "tv" -> "test",
      "p" -> "web",
      "ue_px" -> uePxInvalidAddToCart
    )
    val payloadWithManyEvents = postPayload(
      List(
        pageViewParams(siblingEventIds(0)),
        throwingEventParams,
        pageViewParams(siblingEventIds(1))
      )
    )
    val input = GoodBatch(List(pageView(goodEventId), payloadWithManyEvents))

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <-
          runTest(etlTstamp, inputStream, registryLookup = throwingAddToCartLookup(new RuntimeException("Simulated unexpected error"))) {
            case control =>
              for {
                _ <- Processing.stream(control.environment).compile.drain
                state <- control.state.get
              } yield {
                val bad = state.collect { case Action.SentToBad(b) => b }.flatten.map(_.bad).toList
                val enriched = state.collect { case Action.SentToEnriched(e) => e }.flatten.toList
                (bad must beLike {
                  case List(BadRow.GenericError(_, failure, Payload.RawPayload(raw))) =>
                    (failure.errors.head must contain("Simulated unexpected error")) and
                      (rawEventParameters(raw) must beEqualTo(throwingEventParams))
                }) and
                  (enriched.map(_.event.event_id) must containTheSameElementsAs(goodEventId :: siblingEventIds)) and
                  (state must contain(Action.Checkpointed(List(token))))
              }
          }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e11 = {
    val goodEventId = UUID.randomUUID
    val throwingEventId = UUID.randomUUID

    val throwingPayload = pageView(throwingEventId)
    val input = GoodBatch(List(pageView(goodEventId), throwingPayload))

    // Throws directly, before an `F` is returned, like an adapter that evaluates its input eagerly
    val throwingAdapterRegistry: AdapterRegistry[IO] =
      new AdapterRegistry[IO](SpecHelpers.adaptersSchemas, AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults)) {
        override def toRawEvents(
          payload: CollectorPayload,
          client: IgluCirceClient[IO],
          processor: Processor,
          registryLookup: RegistryLookup[IO],
          maxJsonDepth: Int,
          etlTstamp: Instant
        ): IO[Validated[BadRow, List[RawEvent]]] =
          if (payload.querystring.exists(_.getValue == throwingEventId.toString))
            throw new RuntimeException("Simulated synchronous error")
          else super.toRawEvents(payload, client, processor, registryLookup, maxJsonDepth, etlTstamp)
      }

    def parse(bytes: Array[Byte]) =
      ThriftLoader.toCollectorPayload(bytes, Processor(MockEnvironment.appInfo.name, MockEnvironment.appInfo.version), etlTstamp)

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, adapterRegistry = throwingAdapterRegistry) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val bad = state.collect { case Action.SentToBad(b) => b }.flatten.map(_.bad).toList
                           val enriched = state.collect { case Action.SentToEnriched(e) => e }.flatten.toList
                           (bad must beLike {
                             case List(BadRow.GenericError(_, failure, Payload.RawPayload(raw))) =>
                               (failure.errors.head must contain("Simulated synchronous error")) and
                                 (parse(Base64.getDecoder.decode(raw)) must beEqualTo(parse(throwingPayload.toRaw)))
                           }) and
                             (enriched.map(_.event.event_id) must beEqualTo(List(goodEventId))) and
                             (state must contain(Action.Checkpointed(List(token))))
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e12 = {
    val payloadWithManyEvents = postPayload(
      List(
        pageViewParams(UUID.randomUUID),
        Map("e" -> "ue", "eid" -> UUID.randomUUID.toString, "tv" -> "test", "p" -> "web", "ue_px" -> uePxInvalidAddToCart)
      )
    )
    val input = GoodBatch(List(payloadWithManyEvents))

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        result <- runTest(etlTstamp, inputStream, registryLookup = throwingAddToCartLookup(new SimulatedFatalError))(control =>
                    Processing.stream(control.environment).compile.drain
                  ).attempt
      } yield result must beLeft(haveClass[SimulatedFatalError])

    TestControl.executeEmbed(io)
  }

  def e13 = {
    val input = GoodBatch(List(pageView(UUID.randomUUID)))
    val mocks = Mocks.default.copy(enrichedSinkResponse = Response.ExceptionThrown(new RuntimeException("boom!")))

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount(expectedPageViewMetadataEntities, 1)
      Map(expectedPageViewMetadata -> entities)
    }

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, mocks = mocks) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain.voidError
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(1),
                             Action.AddedMetadata(expectedMetadata),
                             Action.BecameUnhealthy(RuntimeService.EnrichedSink)
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e14 = {
    val eventId = UUID.randomUUID
    val input = GoodBatch(List(invalidAddToCart(eventId)))
    val mocks = Mocks.default.copy(failedSinkResponse = Response.ExceptionThrown(new RuntimeException("boom!")))

    val expectedBad = List(Bad(expectedBadSV(eventId), None, Map.empty))

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, mocks = mocks) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain.voidError
                           state <- control.state.get
                         } yield state should beOneOf(
                           failingSinkOutcomes(
                             RuntimeService.FailedSink,
                             Vector(Action.SentToBad(expectedBad), Action.AddedBadCountMetric(1))
                           ): _*
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e15 = {
    val eventId = UUID.randomUUID
    val input = GoodBatch(List(invalidAddToCart(eventId)))
    val mocks = Mocks.default.copy(badSinkResponse = Response.ExceptionThrown(new RuntimeException("boom!")))

    val expectedFailed = List(Failed(expectedFailedSV(eventId), None, Map.empty))

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, mocks = mocks) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain.voidError
                           state <- control.state.get
                         } yield state should beOneOf(
                           failingSinkOutcomes(
                             RuntimeService.BadSink,
                             Vector(Action.SentToFailed(expectedFailed), Action.AddedFailedCountMetric(1))
                           ): _*
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  /**
   * The actions recorded when one sink fails while a sibling sink runs in parallel to it.
   *
   * The sibling is cancelled when the failing sink raises its error, so it may have recorded none, some or
   * all of its actions, before or after the app is marked unhealthy. No outcome includes a checkpoint.
   */
  private def failingSinkOutcomes(
    failingService: RuntimeService,
    siblingActions: Vector[Action]
  ): Vector[Vector[Action]] = {
    val unhealthy = Action.BecameUnhealthy(failingService)
    (0 to siblingActions.size).toVector.flatMap { n =>
      val sibling = siblingActions.take(n)
      (0 to n).map(i => Vector(Action.AddedRawCountMetric(1)) ++ sibling.take(i) ++ Vector(unhealthy) ++ sibling.drop(i))
    }
  }

  /** Lookups of the add_to_cart schema throw `error` directly, without returning an `IO` */
  private def throwingAddToCartLookup(error: => Throwable): RegistryLookup[IO] =
    new RegistryLookup[IO] {
      def lookup(registry: Registry, schemaKey: SchemaKey): IO[Either[RegistryError, Json]] =
        if (schemaKey.name == "add_to_cart") throw error
        else SpecHelpers.registryLookup.lookup(registry, schemaKey)

      def list(
        registry: Registry,
        vendor: String,
        name: String,
        model: Int
      ): IO[Either[RegistryError, SchemaList]] =
        SpecHelpers.registryLookup.list(registry, vendor, name, model)
    }

  private def pageViewParams(eventId: UUID): Map[String, String] =
    Map("e" -> "pv", "eid" -> eventId.toString, "tv" -> "test", "p" -> "web", "aid" -> appID)

  /** A tp2 POST collector payload holding several events */
  private def postPayload(events: List[Map[String, String]]): CollectorPayload = {
    val body = Json.obj(
      "schema" -> Json.fromString("iglu:com.snowplowanalytics.snowplow/payload_data/jsonschema/1-0-4"),
      "data" -> Json.fromValues(events.map(e => Json.fromFields(e.map { case (k, v) => k -> Json.fromString(v) })))
    )
    pageView(UUID.randomUUID).copy(querystring = Nil, contentType = Some("application/json"), body = Some(body.noSpaces.getBytes(UTF_8)))
  }

  /** The parameters of the raw event held as JSON in a bad row payload */
  private def rawEventParameters(raw: String): Map[String, String] =
    parser
      .parse(raw)
      .flatMap(_.hcursor.downField("parameters").as[List[Json]])
      .map(_.flatMap { nvp =>
        for {
          name <- nvp.hcursor.get[String]("name").toOption
          value <- nvp.hcursor.get[String]("value").toOption
        } yield name -> value
      }.toMap)
      .getOrElse(Map.empty)

  private class SimulatedFatalError extends FatalEnrichError("Simulated fatal error")

  def e16 = {
    // The Vercel adapter can legitimately return no events at all, e.g. when every log entry is filtered out.
    // Such a payload produces no good, failed or bad output, but its input must still be checkpointed,
    // and the batches around it must be unaffected.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val filteredOut = {
      val entry =
        """{"requestId":"req-1","proxy":{"timestamp":1700000000000,"scheme":"https","host":"example.com","path":"/page",""" +
          """"userAgent":["Mozilla/5.0 (Macintosh) Safari/605.1.15"]}}"""
      CollectorPayload(
        CollectorPayload.Api("com.vercel", "v1"),
        List(new org.apache.http.message.BasicNameValuePair("user_agents", "claudebot")),
        Some("application/x-ndjson"),
        Some(entry.getBytes(UTF_8)),
        CollectorPayload.Source("ssc-test", "UTF-8", None),
        CollectorPayload.Context(new org.joda.time.DateTime(collectorTstamp.toEpochMilli), None, None, None, Nil, None)
      )
    }

    val batch1 = GoodBatch(List(pageView(eventId1)))
    val filteredBatch = GoodBatch(List(filteredOut))
    val batch3 = GoodBatch(List(pageView(eventId2)))

    val expectedEnriched = List(
      Enriched(expectedPageView(eventId1), None, Map("app_id" -> "test_app")),
      Enriched(expectedPageView(eventId2), None, Map("app_id" -> "test_app"))
    )

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        token3 <- IO.unique
        inputStream = mkGoodStream((batch1, token1), (filteredBatch, token2), (batch3, token3))
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enriched = state.collect { case Action.SentToEnriched(e) => e }.flatten.toList
                           val failed = state.collect { case Action.SentToFailed(f) => f }.flatten.toList
                           val bad = state.collect { case Action.SentToBad(b) => b }.flatten.toList
                           val checkpointed = state.collect { case Action.Checkpointed(tokens) => tokens }.flatten.toList
                           (enriched must beEqualTo(expectedEnriched)) and
                             (failed must beEmpty) and
                             (bad must beEmpty) and
                             (checkpointed must beEqualTo(List(token1, token2, token3)))
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

}

object ProcessingSpec {
  def runTest[A](
    etlTstamp: Instant,
    input: Stream[IO, TokenedEvents],
    enrichmentsConfs: List[EnrichmentConf] = Nil,
    mocks: Mocks = Mocks.default,
    exitOnJsCompileError: Boolean = true,
    decompression: DecompressionConfig = DecompressionConfig(10000000, 10000000),
    compression: Config.Compression = Config.Compression(enabled = false, `type` = Config.Compression.ZSTD, gzipCompressionLevel = 6,
      zstdCompressionLevel = 9),
    registryLookup: RegistryLookup[IO] = SpecHelpers.registryLookup,
    sinkMaxSize: Int = 1024 * 1024,
    adapterRegistry: AdapterRegistry[IO] = MockEnvironment.testAdapterRegistry
  )(
    f: MockEnvironment => IO[A]
  ): IO[A] =
    IO.sleep(etlTstamp.toEpochMilli.millis) >>
      MockEnvironment
        .build(
          input,
          enrichmentsConfs,
          mocks,
          exitOnJsCompileError,
          Set.empty,
          registryLookup,
          decompression,
          compression,
          sinkMaxSize,
          adapterRegistry
        )
        .use { env =>
          f(env)
        }

  /**
   * Since sink actions are run parallel, exact order of sink actions can't be known.
   * To be able to test the results in the tests, permutations of actions are created here.
   */
  def sinkActionsPermutations(
    actions: Vector[MockEnvironment.Action],
    sinkActionStart: Int,
    sinkActionFinish: Int
  ): Vector[Vector[MockEnvironment.Action]] = {
    val sublist = actions.slice(sinkActionStart, sinkActionFinish)
    val perms = sublist.grouped(2).toVector.permutations.map(_.flatten).toVector
    perms.map(v => actions.take(sinkActionStart) ++ v ++ actions.drop(sinkActionFinish))
  }

}
