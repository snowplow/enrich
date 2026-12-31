/*
 * Copyright (c) 2022-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.kinesis

import java.io._
import java.net._
import java.util.UUID

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import cats.Id

import cats.effect.IO
import cats.effect.kernel.Resource

import cats.effect.testing.specs2.CatsEffect

import com.snowplowanalytics.snowplow.streams.kinesis.{
  BackoffPolicy,
  KinesisFactory,
  KinesisHttpSourceConfig,
  KinesisSinkConfig,
  KinesisSinkConfigM,
  KinesisSourceConfig
}

import com.snowplowanalytics.snowplow.enrich.core.Utils

object utils extends CatsEffect {

  def run(
    enrichKinesis: EnrichKinesis,
    nbEnriched: Long,
    nbBad: Long = 0L,
    nbGoodDrop: Long = 0L,
    nbBadDrop: Long = 0L
  ): IO[Utils.Output] = {
    val rawSinkConfig = sinkConfig(enrichKinesis.rawStream)
    val enrichedSourceConfig = sourceConfig(enrichKinesis.enrichedStream)
    val failedSourceConfig = sourceConfig(enrichKinesis.failedStream)
    val badSourceConfig = sourceConfig(enrichKinesis.badStream)

    setSdkEndpoints(enrichKinesis.localstack) >> KinesisFactory.resource[IO].use { factory =>
      Utils.runEnrichPipe(
        factory,
        rawSinkConfig,
        enrichedSourceConfig,
        failedSourceConfig,
        badSourceConfig,
        nbEnriched,
        nbBad,
        nbGoodDrop,
        nbBadDrop
      )
    }
  }

  /**
   * The SDK reads these JVM-wide properties when a client is built, so specs with different
   * LocalStack containers must not run at the same time (`Test / parallelExecution := false`
   * on `itKinesis`).
   */
  private def setSdkEndpoints(localstack: Localstack): IO[Unit] =
    IO {
      val endpoint = s"http://${localstack.host}:${localstack.mappedPort}"
      List("aws.endpointUrlKinesis", "aws.endpointUrlDynamoDb", "aws.endpointUrlCloudWatch")
        .foreach(System.setProperty(_, endpoint))
    }

  def sourceConfig(streamName: String) =
    KinesisHttpSourceConfig(
      kinesis = KinesisSourceConfig(
        appName = UUID.randomUUID().toString,
        streamName = streamName,
        workerIdentifier = "test-worker",
        initialPosition = KinesisSourceConfig.InitialPosition.TrimHorizon,
        retrievalMode = KinesisSourceConfig.Retrieval.Polling(500, 200.millis),
        leaseDuration = 5.seconds,
        maxLeasesToStealAtOneTimeFactor = BigDecimal(2),
        checkpointThrottledBackoffPolicy = BackoffPolicy(minBackoff = 100.millis, maxBackoff = 1.second),
        debounceCheckpoints = 1.second,
        maxRetries = 10,
        apiCallAttemptTimeout = 15.seconds
      ),
      http = None
    )

  def sinkConfig(streamName: String): KinesisSinkConfig =
    KinesisSinkConfigM[Id](
      streamName = streamName,
      throttledBackoffPolicy = BackoffPolicy(minBackoff = 100.millis, maxBackoff = 1.second),
      recordLimit = 500,
      byteLimit = 1024 * 1024 * 1024,
      maxRetries = 10
    )

  trait StatsdAdmin {
    def get(metricType: String): IO[String]
    def getCounters = get("counters")
    def getGauges = get("gauges")
  }

  def mkStatsdAdmin(host: String, port: Int): Resource[IO, StatsdAdmin] =
    for {
      socket <- Resource.make(IO.blocking(new Socket(host, port)))(s => IO(s.close()))
      toStatsd <- Resource.make(IO(new PrintWriter(socket.getOutputStream(), true)))(pw => IO(pw.close()))
      fromStatsd <- Resource.make(IO(new BufferedReader(new InputStreamReader(socket.getInputStream()))))(br => IO(br.close()))
    } yield new StatsdAdmin {
      def get(metricType: String): IO[String] =
        for {
          _ <- IO.blocking(toStatsd.println(metricType))
          stats <- IO.blocking(fromStatsd.lines().iterator().asScala.takeWhile(!_.toLowerCase().contains("end")).mkString("\n"))
        } yield stats
    }
}
