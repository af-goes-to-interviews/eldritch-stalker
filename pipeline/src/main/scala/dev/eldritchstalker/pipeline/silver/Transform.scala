package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino.FleetRegistryOps
import dev.eldritchstalker.devicerino.domain.DeviceType.Sound
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.{BronzeDb, JsonSchemas}
import org.apache.spark.sql.SparkSession
import pureconfig.ConfigSource

import java.nio.file.Path
import scala.io.Source
import scala.util.Using

object Transform extends LazyLogging:

  def run(): Unit =

    val fleetConfigFilePath = "/opt/app/iot-devices-fleet.json"

    println(s"---> GOT FLEET CONFIG FILE PATH $fleetConfigFilePath")
    FleetRegistryOps.load(Path.of(fleetConfigFilePath)) match
      case Left(problem) => println(s"PROBLEM AT FLEET CONFIG ${problem.getMessage}")
      case Right(devices) => println(s"LOADED FLEET: ${devices.findByType(Sound)}")


    val cfg = ConfigSource.default.loadOrThrow[TransformationConfig]
    logger.info(s"Loaded configuration $cfg")

    Using.resource(SparkSession.builder().appName("eldritch-stalker-transformer").getOrCreate()): spark =>
      val raw = spark.read
        .format("mongodb")
        .option("connection.uri", cfg.mongo.connectionStr)
        .option("database", BronzeDb.Name)
        .option("collection", BronzeDb.RawCollectionName)
        .option("aggregation.pipeline", """{"$match": {"batch_id": -1}}""") // TODO: replace -1 with batchId from Airflow
        .schema(JsonSchemas.msgSchema)
        .load()

      val (valid, invalid) = PayloadClassifier.run(raw)

      println(s"DID STUFF")



