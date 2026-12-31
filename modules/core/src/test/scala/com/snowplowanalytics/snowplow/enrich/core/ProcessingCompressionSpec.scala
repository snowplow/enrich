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

import java.util.UUID

import scala.annotation.nowarn
import scala.concurrent.duration._

import org.specs2.Specification

import cats.effect.IO

import cats.effect.testkit.TestControl

import cats.effect.testing.specs2.CatsEffect

import com.snowplowanalytics.snowplow.streams.compression.DecompressionConfig

import com.snowplowanalytics.snowplow.enrich.core.CompressionTestUtils._

import MockEnvironment._
import EventUtils._

class ProcessingCompressionSpec extends Specification with CatsEffect {
  import ProcessingSpec._

  def is = s2"""
  Enrich should:
    Process compressed GZIP input with multiple batched payloads $e1
    Process compressed ZSTD input with multiple batched payloads $e2
    Process mixed compressed and uncompressed inputs $e3
    Process mixed inputs with different compression types $e4
    Split compressed batch when exceeding maxBytesInBatch limit $e5
    Emit bad rows for compressed payloads exceeding maxBytesSinglePayload limit $e6
    Compress enriched output with GZIP $e7
    Compress enriched output with ZSTD $e8
    Compress enriched output into multiple batches when maxRecordSize is exceeded $e9
    Emit size violation bad rows for enriched events that exceed maxRecordSize after compression $e10
    Exclude bytes of size-violation records from good_bytes on a mixed batch $e11
    Reuse one compressor correctly across successive good batches $e12
    Reuse one compressor correctly when a batch has no good events $e13
  """

  // Compressed input processing

  def e1 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventId3 = UUID.randomUUID

    val input = CompressedBatch(List(pageView(eventId1), pageView(eventId2), pageView(eventId3)), CompressionType.GZIP)

    val expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId1),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId2),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId3),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount(expectedPageViewMetadataEntities, 3)
      Map(expectedPageViewMetadata -> entities)
    }

    val io =
      for {
        token <- IO.unique
        inputStream = mkCompressedStream((input, token))
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(3),
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(expectedEnriched),
                             Action.AddedEnrichedCountMetric(3),
                             Action.AddedEnrichedBytesMetric(1047),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMinutes, MINUTES)),
                             Action.Checkpointed(List(token))
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e2 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val input = CompressedBatch(List(pageView(eventId1), pageView(eventId2)), CompressionType.ZSTD)

    val expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId1),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId2),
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
        inputStream = mkCompressedStream((input, token))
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

  def e3 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventId3 = UUID.randomUUID
    val eventId4 = UUID.randomUUID

    val uncompressedBatch = GoodBatch(List(pageView(eventId1)))
    val compressedBatch = CompressedBatch(List(pageView(eventId2), pageView(eventId3)), CompressionType.GZIP)
    val uncompressedBatch2 = GoodBatch(List(pageView(eventId4)))

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        token3 <- IO.unique
        uncompressedStream1 = mkGoodStream((uncompressedBatch, token1))
        compressedStream = mkCompressedStream((compressedBatch, token2))
        uncompressedStream2 = mkGoodStream((uncompressedBatch2, token3))
        inputStream = uncompressedStream1 ++ compressedStream ++ uncompressedStream2
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val rawCountMetrics = state.collect { case Action.AddedRawCountMetric(count) => count }
                           val enrichedCountMetrics = state.collect { case Action.AddedEnrichedCountMetric(count) => count }
                           val checkpointedTokens = state.collect { case Action.Checkpointed(tokens) => tokens }.flatten.toList
                           val totalEnriched = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList

                           rawCountMetrics.sum should beEqualTo(4)
                           enrichedCountMetrics.sum should beEqualTo(4)
                           totalEnriched.length should beEqualTo(4)
                           checkpointedTokens should containTheSameElementsAs(List(token1, token2, token3))
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e4 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventId3 = UUID.randomUUID
    val eventId4 = UUID.randomUUID
    val eventId5 = UUID.randomUUID

    val compressedBatch1 = CompressedBatch(List(pageView(eventId1), pageView(eventId2)), CompressionType.GZIP)
    val uncompressedBatch = GoodBatch(List(pageView(eventId3)))
    val compressedBatch2 = CompressedBatch(List(pageView(eventId4), pageView(eventId5)), CompressionType.ZSTD)

    val expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId1),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId2),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId3),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId4),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId5),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        token3 <- IO.unique
        compressedStream1 = mkCompressedStream((compressedBatch1, token1))
        uncompressedStream = mkGoodStream((uncompressedBatch, token2))
        compressedStream2 = mkCompressedStream((compressedBatch2, token3))
        inputStream = compressedStream1 ++ uncompressedStream ++ compressedStream2
        assertion <- runTest(etlTstamp, inputStream) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val rawCountMetrics = state.collect { case Action.AddedRawCountMetric(count) => count }
                           val enrichedCountMetrics = state.collect { case Action.AddedEnrichedCountMetric(count) => count }
                           val checkpointedTokens = state.collect { case Action.Checkpointed(tokens) => tokens }.flatten.toList
                           val totalEnriched = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList

                           rawCountMetrics.sum should beEqualTo(5) // 2+1+2 = 5
                           enrichedCountMetrics.sum should beEqualTo(5) // 2+1+2 = 5
                           totalEnriched.length should beEqualTo(5)
                           totalEnriched should containTheSameElementsAs(expectedEnriched)
                           checkpointedTokens should containTheSameElementsAs(List(token1, token2, token3))
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e5 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val largePayload1 = pageView(eventId1).copy(
      querystring = pageView(eventId1).querystring ++ List.fill(100)(
        new org.apache.http.message.BasicNameValuePair("large_param", "x" * 50)
      )
    )
    val largePayload2 = pageView(eventId2).copy(
      querystring = pageView(eventId2).querystring ++ List.fill(100)(
        new org.apache.http.message.BasicNameValuePair("large_param", "y" * 50)
      )
    )

    val input = CompressedBatch(
      List(largePayload1, largePayload2),
      CompressionType.GZIP
    )

    val expectedEnriched =
      List(
        Enriched(
          expectedPageView(eventId1),
          None,
          Map("app_id" -> "test_app")
        ),
        Enriched(
          expectedPageView(eventId2),
          None,
          Map("app_id" -> "test_app")
        )
      )

    val expectedMetadata = {
      val entities = Metadata.EntitiesAndCount(expectedPageViewMetadataEntities, 1)
      Map(expectedPageViewMetadata -> entities)
    }

    val io =
      for {
        token <- IO.unique
        inputStream = mkCompressedStream((input, token))
        // Use very small maxBytesInBatch to force splitting of the decompressed payloads
        smallBatchConfig = DecompressionConfig(maxBytesSinglePayload = 10000000, maxBytesInBatch = 1000)
        assertion <- runTest(etlTstamp, inputStream, decompression = smallBatchConfig) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(1), // First payload processed
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(List(expectedEnriched.head)),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(349),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMicros, MICROSECONDS)),
                             Action.AddedRawCountMetric(1), // Second payload processed
                             Action.AddedMetadata(expectedMetadata),
                             Action.SentToEnriched(List(expectedEnriched(1))),
                             Action.AddedEnrichedCountMetric(1),
                             Action.AddedEnrichedBytesMetric(349),
                             Action.SetE2ELatencyMetric(Duration(etlLatency.toMicros, MICROSECONDS)),
                             Action.Checkpointed(List(token)) // Token attached to final result
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e6 = {
    // Test: Verify that compressed payloads exceeding maxBytesSinglePayload limit generate size violation bad rows
    // Key insight: The system checks the RAW payload size (what would be decompressed) against the limit,
    // NOT the compressed batch size. This prevents memory exhaustion from decompressing huge payloads.

    val eventId = UUID.randomUUID

    // Create a simple payload (just x=y parameter). Despite being simple, the raw Thrift serialization
    // produces ~222 bytes due to all the metadata, headers, and field structures.
    val oversizedPayload = pageView(eventId).copy(
      querystring = List(new org.apache.http.message.BasicNameValuePair("x", "y"))
    )

    val input = CompressedBatch(List(oversizedPayload), CompressionType.GZIP)

    // Set a very small limit (50 bytes) that the raw payload will exceed
    val maxSize = 50

    // Generate the compressed batch and base64 payload that will be stored in the bad row
    val compressedBytes = createCompressedStream(List(oversizedPayload).map(_.toRaw), CompressionType.GZIP)
    val base64Payload = java.util.Base64.getEncoder.encodeToString(compressedBytes.array())

    // The decompressor reads the 4-byte size from the compressed stream header and compares it to maxSize.
    // This size represents the raw payload that would be decompressed (~222 bytes), not the compressed
    // batch size (~187 bytes). If rawSize > maxSize, it creates RecordTooBig BEFORE actually decompressing.
    val actualCompressedSize = oversizedPayload.toRaw.length // ~222 bytes

    // Expected behavior: The system should create a SizeViolation bad row containing:
    // - maxSize (50): The configured limit
    // - actualCompressedSize (~222): The raw payload size that would exceed the limit
    // - Descriptive message about the size violation
    // - base64Payload: The original compressed batch for debugging
    val expectedBad =
      List(
        Bad(
          expectedBadSizeViolation(
            maxSize,
            actualCompressedSize,
            s"Payload will exceed maximum allowed size of $maxSize after gzip decompression",
            base64Payload
          ),
          None,
          Map.empty
        )
      )

    val io =
      for {
        token <- IO.unique
        inputStream = mkCompressedStream((input, token))
        restrictiveConfig = DecompressionConfig(maxBytesSinglePayload = maxSize, maxBytesInBatch = 10000000)
        assertion <- runTest(etlTstamp, inputStream, decompression = restrictiveConfig) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield state should beEqualTo(
                           Vector(
                             Action.AddedRawCountMetric(1), // Oversized payload processed
                             Action.SentToBad(expectedBad), // Size violation bad row created
                             Action.AddedBadCountMetric(1), // Bad count metric updated
                             Action.Checkpointed(List(token)) // Token attached to final result
                           )
                         )
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  // Compressed output

  def e7 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId1), pageView(eventId2)))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty)
      )

    val gzipCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.GZIP,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, compression = gzipCompression) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (enrichedMetrics must beEqualTo(2)) and // For one compressed record
                             (enrichedBytesMetric must beEqualTo(698L))): @nowarn("msg=type was inferred to be")
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e8 = {
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId1), pageView(eventId2)))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty)
      )

    val zstdCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.ZSTD,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, compression = zstdCompression) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (enrichedMetrics must beEqualTo(2)) and // For one compressed record
                             (enrichedBytesMetric must beEqualTo(698L))): @nowarn("msg=type was inferred to be")
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e9 = {
    // Use 3 events with a small sinkMaxSize to force splitting into multiple compressed batches.
    // sinkMaxSize = 300 bytes is large enough to hold one compressed event (typically ~150-250 bytes
    // including the 6-byte compressor overhead) but too small to hold three events in the same batch.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventId3 = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId1), pageView(eventId2), pageView(eventId3)))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty),
        Enriched(expectedPageView(eventId3), None, Map.empty)
      )

    val gzipCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.GZIP,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, compression = gzipCompression, sinkMaxSize = 300) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (enrichedMetrics must beEqualTo(3)) and
                             (enrichedBytesMetric must beEqualTo(1047L))): @nowarn("msg=type was inferred to be")
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e10 = {
    // Use a sinkMaxSize smaller than any compressed event to force all events into size violation bad rows.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID

    val input = GoodBatch(List(pageView(eventId1), pageView(eventId2)))

    val gzipCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.GZIP,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, compression = gzipCompression, sinkMaxSize = 50) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val badActions = state.collect { case Action.SentToBad(bads) => bads }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesActions = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }
                           ((enrichedActions must beEmpty) and
                             (badActions must haveSize(2)) and
                             (enrichedMetrics must beEqualTo(0)) and
                             (enrichedBytesActions must beEmpty) and
                             (badActions.head.bad.compact must contain(
                               "exceeds the maximum allowed size of 50 bytes after compression"
                             ))): @nowarn(
                             "msg=type was inferred to be"
                           )
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e11 = {
    // Mixed batch exercises the size-violation exclusion arm: the metric must
    // reflect only the good records' bytes, not the oversized one.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventIdBig = UUID.randomUUID

    // `page` → `page_title` (2000-char limit, not URL-parsed). Random UUID hex
    // resists gzip enough that the ~1944-char value stays > 700 bytes compressed.
    val bigTitle = (1 to 54).map(_ => UUID.randomUUID.toString).mkString
    val oversizedPayload = pageView(eventIdBig).copy(
      querystring = pageView(eventIdBig).querystring ++ List(
        new org.apache.http.message.BasicNameValuePair("page", bigTitle)
      )
    )

    val input = GoodBatch(List(pageView(eventId1), pageView(eventId2), oversizedPayload))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty)
      )

    val gzipCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.GZIP,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token <- IO.unique
        inputStream = mkGoodStream((input, token))
        assertion <- runTest(etlTstamp, inputStream, compression = gzipCompression, sinkMaxSize = 700) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val badActions = state.collect { case Action.SentToBad(bads) => bads }.flatten.toList
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (badActions must haveSize(1)) and
                             (enrichedBytesMetric must beEqualTo(698L)) and
                             (badActions.head.bad.compact must contain(
                               "exceeds the maximum allowed size of 700 bytes after compression"
                             ))): @nowarn(
                             "msg=type was inferred to be"
                           )
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e12 = {
    // The Environment holds one long-lived compressor that is reset and reused for every batch. Reuse
    // must be correct across batch boundaries: batch 2 must decompress correctly even though batch 1
    // already drove the same instance through reset/addRecord/result (and thus a finish()) before it.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventId3 = UUID.randomUUID
    val eventId4 = UUID.randomUUID

    val batch1 = GoodBatch(List(pageView(eventId1), pageView(eventId2)))
    val batch2 = GoodBatch(List(pageView(eventId3), pageView(eventId4)))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty),
        Enriched(expectedPageView(eventId3), None, Map.empty),
        Enriched(expectedPageView(eventId4), None, Map.empty)
      )

    // zstd is the higher-risk engine for reuse: it carries a native ZstdCompressCtx across batches,
    // so a stale window or an incomplete reset corrupts batch 2's frame rather than throwing.
    val zstdCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.ZSTD,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        inputStream = mkGoodStream((batch1, token1), (batch2, token2))
        assertion <- runTest(etlTstamp, inputStream, compression = zstdCompression) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (enrichedMetrics must beEqualTo(4)) and
                             (enrichedBytesMetric must beEqualTo(1396L))): @nowarn("msg=type was inferred to be")
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }

  def e13 = {
    // A batch with no good events (all invalid) sandwiched between two good batches. compressBatch
    // resets the compressor for the empty batch but never takes `result`, so the next batch's reset
    // follows an unfinished one. The following good batch must still decompress correctly, and the
    // empty batch must not emit a compressed frame.
    val eventId1 = UUID.randomUUID
    val eventId2 = UUID.randomUUID
    val eventIdBad = UUID.randomUUID
    val eventId3 = UUID.randomUUID
    val eventId4 = UUID.randomUUID

    val batch1 = GoodBatch(List(pageView(eventId1), pageView(eventId2)))
    val emptyGoodBatch = GoodBatch(List(invalidAddToCart(eventIdBad)))
    val batch3 = GoodBatch(List(pageView(eventId3), pageView(eventId4)))

    val expectedEnriched =
      List(
        Enriched(expectedPageView(eventId1), None, Map.empty),
        Enriched(expectedPageView(eventId2), None, Map.empty),
        Enriched(expectedPageView(eventId3), None, Map.empty),
        Enriched(expectedPageView(eventId4), None, Map.empty)
      )

    val zstdCompression = Config.Compression(
      enabled = true,
      `type` = Config.Compression.ZSTD,
      gzipCompressionLevel = 6,
      zstdCompressionLevel = 9
    )

    val io =
      for {
        token1 <- IO.unique
        token2 <- IO.unique
        token3 <- IO.unique
        inputStream = mkGoodStream((batch1, token1), (emptyGoodBatch, token2), (batch3, token3))
        assertion <- runTest(etlTstamp, inputStream, compression = zstdCompression) {
                       case control =>
                         for {
                           _ <- Processing.stream(control.environment).compile.drain
                           state <- control.state.get
                         } yield {
                           val enrichedActions = state.collect { case Action.SentToEnriched(enriched) => enriched }.flatten.toList
                           val badActions = state.collect { case Action.SentToBad(bads) => bads }.flatten.toList
                           val enrichedMetrics = state.collect { case Action.AddedEnrichedCountMetric(n) => n }.sum
                           val enrichedBytesMetric = state.collect { case Action.AddedEnrichedBytesMetric(n) => n }.sum
                           ((enrichedActions must containTheSameElementsAs(expectedEnriched)) and
                             (badActions must haveSize(1)) and
                             (enrichedMetrics must beEqualTo(4)) and
                             (enrichedBytesMetric must beEqualTo(1396L))): @nowarn("msg=type was inferred to be")
                         }
                     }
      } yield assertion

    TestControl.executeEmbed(io)
  }
}
