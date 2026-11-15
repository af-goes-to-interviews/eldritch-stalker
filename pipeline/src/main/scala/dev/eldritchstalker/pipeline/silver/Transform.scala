package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino.FleetRegistryOps
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.JsonSchemas
import dev.eldritchstalker.pipeline.domain.TransformationTrouble
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StringType
import pureconfig.ConfigSource

import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using

object Transform extends LazyLogging:

  private val FleetRegistryFileLoc = "/opt/app/iot-devices-fleet.json"

  def run(): Either[TransformationTrouble, Unit] =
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
          val raw = spark.read
            .format("mongodb")
            .option("connection.uri", cfg.mongo.connectionStr)
            .option("database", BronzeDb.Name)
            .option("collection", BronzeDb.RawCollectionName)
            .option(
              "aggregation.pipeline",
              """{"$match": {"batch_id": -1}}""",
            ) // TODO: replace -1 with batchId from Airflow
            .schema(JsonSchemas.msgSchema)
            .load()

          val (validStructure, invalidStructure) = PayloadStructureValidator.run(raw)
          val deduplicated = Deduplicator.run(validStructure)
          val (valid, invalid) = PayloadDomainValidator.run(
            spark.createDataFrame(devicesCfg.toRows.map(Row.fromTuple).asJava, JsonSchemas.deviceCfgSchema),
            deduplicated,
          )

          StagingHandler.save(cfg.postgresql, valid)
          StagingHandler.merge(cfg.postgresql)

          RejectionHandler.run(cfg.mongo, invalidStructure, invalid)

          println(s"DID STUFF")

          println(
            s"---> loaded ${raw.count()}; failed structural checks=${invalidStructure.count()}; failed domain checks=${invalid.count()}; inserted: ${valid.count()}",
          )

          Right(())
