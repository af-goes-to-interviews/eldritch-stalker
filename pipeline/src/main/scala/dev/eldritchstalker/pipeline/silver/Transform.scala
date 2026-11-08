package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.{BronzeDb, JsonSchemas}
import org.apache.spark.sql.SparkSession
import pureconfig.ConfigSource

import scala.util.Using

object Transform extends LazyLogging:

  def run(): Unit =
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



