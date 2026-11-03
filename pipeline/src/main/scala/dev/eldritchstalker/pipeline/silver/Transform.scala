package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.BronzeDb
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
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
        .option("aggregation.pipeline", """{"$match": {"batchId": -1}}""") // TODO: replace -1 with batchId from Airflow
        .load()

      println(s"GOT THIS MANY ROWS! ${raw.count()}")

  private val msgSchema = StructType(
    Seq(
      StructField("batch_id", LongType, nullable = false),
      StructField("topic", StringType, nullable = false),
      StructField("received_at", LongType, nullable = false),
      StructField("payload", StringType, nullable = false),
    ),
  )

  private val payloadSchema = StructType(
    Seq(
      StructField("schema_version", IntegerType, nullable = false),
      StructField("device_id", StringType, nullable = false),
      StructField("seq", LongType, nullable = false),
      StructField("ts", StringType, nullable = false),
      StructField("measurement", FloatType, nullable = false),
    ),
  )
