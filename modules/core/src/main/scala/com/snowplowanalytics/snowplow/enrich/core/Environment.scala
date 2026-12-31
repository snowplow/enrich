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

import java.lang.reflect.Field

import scala.concurrent.duration._

import cats.implicits._

import cats.effect.kernel.{Async, Resource, Sync}

import org.http4s.client.{Client => Http4sClient}

import org.typelevel.log4cats.{Logger, SelfAwareStructuredLogger}
import org.typelevel.log4cats.slf4j.Slf4jLogger

import com.snowplowanalytics.snowplow.badrows.{Processor => BadRowProcessor}

import com.snowplowanalytics.iglu.client.resolver.Resolver
import com.snowplowanalytics.iglu.client.resolver.registries.{Http4sRegistryLookup, RegistryLookup}
import com.snowplowanalytics.iglu.client.IgluCirceClient

import com.snowplowanalytics.snowplow.streams.{Factory, Sink, SourceAndAck}
import com.snowplowanalytics.snowplow.streams.compression.{Compressor, CompressorFactory, DecompressionConfig}
import com.snowplowanalytics.snowplow.runtime.{AppHealth, AppInfo, HealthProbe, Sentry}
import com.snowplowanalytics.snowplow.enrich.common.adapters.AdapterRegistry
import com.snowplowanalytics.snowplow.enrich.common.enrichments.EnrichmentRegistry
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.EnrichmentConf.ApiRequestConf
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.sqlquery.SqlExecutionContext
import com.snowplowanalytics.snowplow.enrich.common.utils.{HttpClient => CommonHttpClient}

import com.snowplowanalytics.snowplow.enrich.cloudutils.core.{BlobClientFactory, HttpBlobClient}

/**
 * Resources and runtime-derived configuration needed for processing events
 *
 * @param cpuParallelism
 *   The processing Pipe involves several steps, some of which are cpu-intensive. We run
 *   cpu-intensive steps in parallel, so that on big instances we can take advantage of all cores.
 *   For each of those cpu-intensive steps, `cpuParallelism` controls the parallelism of that step.
 * @param sinkParallelism
 *   Sinking steps aren't cpu-intensive but running them in parallel helps to use CPU better.
 *   Since it isn't cpu-intensive step, we want to control its parallelism differently
 *   then cpu-intensive steps which are controlled with `cpuParallelism`.
 */
case class Environment[F[_]](
  appInfo: AppInfo,
  source: SourceAndAck[F],
  appHealth: AppHealth.Interface[F, String, RuntimeService],
  enrichedSink: Sink[F],
  failedSink: Option[Sink[F]],
  badSink: Sink[F],
  metrics: Metrics[F],
  cpuParallelism: Int,
  sinkParallelism: Int,
  sinkMaxSize: Int,
  adapterRegistry: AdapterRegistry[F],
  enrichmentRegistry: ManagedEnrichmentRegistry[F],
  igluClient: IgluCirceClient[F],
  httpClient: Http4sClient[F],
  registryLookup: RegistryLookup[F],
  validation: Config.Validation,
  partitionKeyField: Option[Field],
  attributeFields: List[Field],
  metadata: Option[MetadataReporter[F]],
  identity: Option[Identity.Api[F]],
  assetsUpdatePeriod: FiniteDuration,
  decompression: DecompressionConfig,
  compressor: Option[Compressor]
) {
  def badRowProcessor = BadRowProcessor(appInfo.name, appInfo.version)
}

object Environment {

  private implicit def logger[F[_]: Sync]: SelfAwareStructuredLogger[F] = Slf4jLogger.getLogger[F]

  def fromConfig[F[_]: Async, FactoryConfig, SourceConfig, SinkConfig, BlobClientsConfig](
    config: Config.Full[FactoryConfig, SourceConfig, SinkConfig, BlobClientsConfig],
    appInfo: AppInfo,
    toFactory: FactoryConfig => Resource[F, Factory[F, SourceConfig, SinkConfig]],
    toBlobClients: BlobClientsConfig => List[BlobClientFactory[F]]
  ): Resource[F, Environment[F]] =
    for {
      _ <- Sentry.enable[F](appInfo, config.main.monitoring.sentry)
      factory <- toFactory(config.main.streams)
      sourceAndAck <- factory.source(config.main.input)
      sourceReporter = sourceAndAck.isHealthy(config.main.monitoring.healthProbe.unhealthyLatency).map(_.showIfUnhealthy)
      appHealth <- Resource.eval(AppHealth.init[F, String, RuntimeService](List(sourceReporter)))
      metrics <- Metrics.build(config.main.monitoring.metrics, sourceAndAck)
      _ <- HealthProbe.resource(config.main.monitoring.healthProbe.port, appHealth, metrics.scrape)
      enrichedSink <- factory.sink(config.main.output.good.sink).onError {
                        case _ => Resource.eval(appHealth.beUnhealthyForRuntimeService(RuntimeService.EnrichedSink))
                      }
      failedSink <- config.main.output.failed.traverse { sinkConfig =>
                      factory
                        .sink(sinkConfig.sink)
                        .onError {
                          case _ => Resource.eval(appHealth.beUnhealthyForRuntimeService(RuntimeService.FailedSink))
                        }
                    }
      badSink <- factory.sink(config.main.output.bad.sink).onError {
                   case _ => Resource.eval(appHealth.beUnhealthyForRuntimeService(RuntimeService.BadSink))
                 }
      cpuParallelism = chooseCpuParallelism(config.main)
      sinkParallelism = chooseSinkParallelism(config.main)
      adapterRegistry = new AdapterRegistry(config.main.adaptersSchemas, config.main.validation.atomicFieldsLimits)
      resolver <- mkResolver[F](config.iglu)
      igluClient <- Resource.eval(IgluCirceClient.fromResolver(resolver, config.iglu.cacheSize, config.main.validation.maxJsonDepth))
      httpClient <- HttpClient.resource[F](config.main.http.client.requestTimeout)
      registryLookup = Http4sRegistryLookup(httpClient, config.main.iglu.maxRetry, config.main.iglu.maxWait)
      enrichmentsConfs <- Resource.eval {
                            EnrichmentRegistry
                              .parse[F](config.enrichments, igluClient, false, registryLookup)
                              .map(
                                _.toEither.valueOr(errors =>
                                  throw new IllegalArgumentException(s"Can't decode enrichments configs: [${errors.mkString_("], [")}]")
                                )
                              )
                          }
      _ <- Resource.eval(Logger[F].info(show"Enabled enrichments: ${enrichmentsConfs.map(_.schemaKey.name).mkString(", ")}"))
      blobClients = HttpBlobClient.wrapHttp4sClient(httpClient) :: toBlobClients(config.main.blobClients)
      apiEnrichmentClient <- enrichmentsConfs.collectFirst { case api: ApiRequestConf => api.api.timeout } match {
                               case Some(timeoutMillis) =>
                                 HttpClient
                                   .resource[F](timeoutMillis.millis)
                                   .map(CommonHttpClient.fromHttp4sClient[F])
                               case None =>
                                 Resource.pure[F, CommonHttpClient[F]](CommonHttpClient.noop[F])
                             }
      sqlEC <- SqlExecutionContext.mk
      managedRegistry <- ManagedEnrichmentRegistry
                           .build(
                             enrichmentsConfs,
                             blobClients,
                             apiEnrichmentClient,
                             sqlEC,
                             config.main.validation.exitOnJsCompileError,
                             config.main.jsAllowedJavaClasses
                           )
                           .flatMap {
                             case Right(r) => Resource.pure[F, ManagedEnrichmentRegistry[F]](r)
                             case Left(error) =>
                               Resource.raiseError[F, ManagedEnrichmentRegistry[F], Throwable](
                                 new IllegalArgumentException(s"Can't build enrichments registry: $error")
                               )
                           }
      metadata <- config.main.metadata.traverse(MetadataReporter.build[F](_, appInfo, httpClient))
      identity <- Resource.eval(config.main.identity.traverse(Identity.build(_, httpClient)))
      compressor <- mkCompressor[F](config.main.compression)
      _ <- Resource.eval(appHealth.beHealthyForSetup)
    } yield Environment(
      appInfo = appInfo,
      source = sourceAndAck,
      appHealth = appHealth,
      enrichedSink = enrichedSink,
      failedSink = failedSink,
      badSink = badSink,
      metrics = metrics,
      cpuParallelism = cpuParallelism,
      sinkParallelism = sinkParallelism,
      sinkMaxSize = config.main.output.good.maxRecordSize,
      adapterRegistry = adapterRegistry,
      enrichmentRegistry = managedRegistry,
      igluClient = igluClient,
      httpClient = httpClient,
      registryLookup = registryLookup,
      validation = config.main.validation,
      partitionKeyField = config.main.output.good.partitionKey,
      attributeFields = config.main.output.good.attributes,
      metadata = metadata,
      assetsUpdatePeriod = config.main.assetsUpdatePeriod,
      identity = identity,
      decompression = config.main.decompression,
      compressor = compressor
    )

  /**
   * Builds the long-lived [[Compressor]] used to compress enriched output, or `None` when
   * compression is disabled.
   *
   * The Compressor reuses off-heap resources (for zstd, a native compression context) across every
   * batch, so it is created once here and its lifetime is owned by this Resource. The algorithm,
   * compression level and target size are all fixed for the lifetime of the app; Processing simply
   * `reset`s this same instance between batches to rewind its off-heap state and start a fresh frame.
   *
   * IMPORTANT: the returned Compressor is NOT thread-safe. It is only ever driven from the single
   * fiber running the `serialize` step of Processing. See the warning comments in Processing before
   * changing how it is used.
   */
  private[core] def mkCompressor[F[_]: Sync](compression: Config.Compression): Resource[F, Option[Compressor]] =
    if (compression.enabled) {
      val factory = compression.`type` match {
        case Config.Compression.GZIP => CompressorFactory.gzip(compression.gzipCompressionLevel)
        case Config.Compression.ZSTD => CompressorFactory.zstd(compression.zstdCompressionLevel)
      }
      factory.resource[F].map(_.some)
    } else
      Resource.pure[F, Option[Compressor]](none)

  private def mkResolver[F[_]: Async](resolverConfig: Resolver.ResolverConfig): Resource[F, Resolver[F]] =
    Resource.eval {
      Resolver
        .fromConfig[F](resolverConfig)
        .leftMap(e => new RuntimeException(s"Error while parsing Iglu resolver config", e))
        .value
        .rethrow
    }

  /**
   * See the description of `cpuParallelism` on the `Environment` class
   *
   * For bigger instances (more cores) we want more parallelism, so that cpu-intensive steps can
   * take advantage of all the cores.
   */
  private def chooseCpuParallelism(config: AnyConfig): Int =
    (Runtime.getRuntime.availableProcessors * config.cpuParallelismFraction)
      .setScale(0, BigDecimal.RoundingMode.UP)
      .toInt

  /**
   * See the description of `sinkParallelism` on the `Environment` class
   */
  private def chooseSinkParallelism(config: AnyConfig): Int =
    (Runtime.getRuntime.availableProcessors * config.sinkParallelismFraction)
      .setScale(0, BigDecimal.RoundingMode.UP)
      .toInt
}
