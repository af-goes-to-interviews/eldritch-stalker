package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino.FleetRegistryOps
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.JsonSchemas
import dev.eldritchstalker.pipeline.domain.TransformationTrouble
import dev.eldritchstalker.pipeline.silver.kit.RunSummary
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import pureconfig.ConfigSource

import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

object Transform extends LazyLogging:

  def run(batchId: Long): Either[TransformationTrouble, RunSummary] =
    logger.info("Starting stage: transformation")

    val cfg = ConfigSource.default.loadOrThrow[TransformationConfig]
    logger.info(s"Loaded configuration $cfg")

    FleetRegistryOps.load(Path.of(cfg.transformation.devicesConfigPath)) match
      case Left(problem)     => Left(TransformationTrouble(problem.message))
      case Right(devicesCfg) =>

        Using.resource(
          SparkSession
            .builder()
            .appName("eldritch-stalker-transformer")
            .config("spark.sql.session.timeZone", "Etc/UTC")
            .getOrCreate(),
        ): spark =>
          for
            raw <- withLogging("load raw messages")(RawHandler.load(spark, cfg.mongo, batchId))
            structureCheckResult <- withLogging("validation of structural constraints")(
              PayloadStructureValidator.run(raw),
            )
            deduplicated <- withLogging("intra-batch deduplication")(Deduplicator.run(structureCheckResult.valid))
            domainCheckResult <- withLogging("validation of domain constraints")(
              PayloadDomainValidator.run(
                spark.createDataFrame(devicesCfg.toRows.map(Row.fromTuple).asJava, JsonSchemas.deviceCfgSchema),
                deduplicated,
              ),
            )
            _ <- withLogging("save to staging")(StagingHandler.save(cfg.postgresql, domainCheckResult.valid))
            _ <- withLogging("merge staging into final")(StagingHandler.merge(cfg.postgresql))
            _ <- withLogging("persist rejected to DLQ")(
              RejectionHandler.persistDlq(cfg.mongo, structureCheckResult.invalid, domainCheckResult.invalid),
            )
            summary = RunSummary(
              batchId,
              raw.count(),
              structureCheckResult.invalid.count(),
              domainCheckResult.invalid.count(),
            )
            _ = AuditHandler.persist(cfg.mongo, summary)
            _ = logger.info(s"Finished stage: transformation, summary=$summary")
          yield summary

  private def withLogging[A](step: String)(doing: => A): Either[TransformationTrouble, A] =
    try
      logger.info(s"Starting step: $step")
      val result = doing
      logger.info(s"Finished step: $step")
      Right(result)
    catch
      case NonFatal(e) =>
        logger.error(s"Failed during step: $step", e)
        Left(TransformationTrouble(s"Failed during step: $step with reason: ${e.getMessage}"))
