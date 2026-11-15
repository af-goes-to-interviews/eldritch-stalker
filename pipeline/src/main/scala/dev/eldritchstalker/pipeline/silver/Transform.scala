package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino.FleetRegistryOps
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.{BronzeDb, JsonSchemas, TransformationTrouble}
import dev.eldritchstalker.pipeline.silver.Transform.withLogging
import dev.eldritchstalker.pipeline.silver.kit.RunSummary
import org.apache.spark.sql.{Row, SparkSession}
import pureconfig.ConfigSource

import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

object Transform extends LazyLogging:

  private val FleetRegistryFileLoc = "/opt/app/iot-devices-fleet.json"

  def run(): Either[TransformationTrouble, Unit] =
    logger.info("Starting stage: transformation")

    FleetRegistryOps.load(Path.of(FleetRegistryFileLoc)) match
      case Left(problem)     => Left(TransformationTrouble(problem.message))
      case Right(devicesCfg) =>
        val cfg = ConfigSource.default.loadOrThrow[TransformationConfig]
        logger.info(s"Loaded configuration $cfg")

        Using.resource(
          SparkSession
            .builder()
            .appName("eldritch-stalker-transformer")
            .config("spark.sql.session.timeZone", "Etc/UTC")
            .getOrCreate(),
        ): spark =>
          for
            raw <- withLogging("")(RawHandler.load(spark, cfg.mongo))
            structureCheckResult <- withLogging("validation of structural constraints")(PayloadStructureValidator.run(raw))
            deduplicated <- withLogging("intra-batch deduplication")(Deduplicator.run(structureCheckResult.valid))
            domainCheckResult <- withLogging("validation of domain constraints")(
              PayloadDomainValidator.run(
                spark.createDataFrame(devicesCfg.toRows.map(Row.fromTuple).asJava, JsonSchemas.deviceCfgSchema),
                deduplicated,
              )
            )
            _ <- withLogging("save to staging")(StagingHandler.save(cfg.postgresql, domainCheckResult.valid))
            _ <- withLogging("merge staging into final")(StagingHandler.merge(cfg.postgresql))
            _ <- withLogging("persist rejected to DLQ")(RejectionHandler.persistDlq(cfg.mongo, structureCheckResult.invalid, domainCheckResult.invalid))
            _ = AuditHandler.persist(cfg.mongo, RunSummary(-1L, raw.count(), structureCheckResult.invalid.count(), domainCheckResult.invalid.count()))
            _ = logger.info("Finished stage: transformation")
          yield Right(())

//          val raw = spark.read
//            .format("mongodb")
//            .option("connection.uri", cfg.mongo.connectionStr)
//            .option("database", BronzeDb.Name)
//            .option("collection", BronzeDb.RawCollectionName)
//            .option(
//              "aggregation.pipeline",
//              """{"$match": {"batch_id": -1}}""",
//            ) // TODO: replace -1 with batchId from Airflow
//            .schema(JsonSchemas.msgSchema)
//            .load()

//          val (validStructure, invalidStructure) =
//            withLogging("validation of structural constraints")(PayloadStructureValidator.run(raw))
//          val deduplicated = withLogging("intra-batch deduplication")(Deduplicator.run(validStructure))
//          val (valid, invalid) = withLogging("validation of domain constraints")(
//            PayloadDomainValidator.run(
//              spark.createDataFrame(devicesCfg.toRows.map(Row.fromTuple).asJava, JsonSchemas.deviceCfgSchema),
//              deduplicated,
//            ),
//          )

//          withLogging("save to staging")(StagingHandler.save(cfg.postgresql, valid))
//          withLogging("merge staging into final")(StagingHandler.merge(cfg.postgresql))
//
//          withLogging("persist rejected to DLQ")(RejectionHandler.persistDlq(cfg.mongo, invalidStructure, invalid))

//          AuditHandler.persist(cfg.mongo, RunSummary(-1L, raw.count(), invalidStructure.count(), invalid.count()))

//          logger.info("Finished stage: transformation")
//          Right(())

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
