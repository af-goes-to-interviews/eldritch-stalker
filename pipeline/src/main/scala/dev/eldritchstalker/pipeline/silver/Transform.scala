package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.Ingest.logger
import dev.eldritchstalker.pipeline.config.TransformationConfig
import dev.eldritchstalker.pipeline.domain.{ BronzeDb, IngestionTrouble, TransformationTrouble }
import org.apache.spark.sql.{ SaveMode, SparkSession }
import org.apache.spark.sql.functions.*
import pureconfig.ConfigSource

import scala.util.{ Try, Using }
import scala.util.control.NonFatal

object Transform extends LazyLogging:
  def run(): Unit =
    val cfg = ConfigSource.default.loadOrThrow[TransformationConfig] 
    
    Using.resource(SparkSession.builder().appName("eldritch-stalker-transformer").getOrCreate()): spark =>
      val raw = spark.read
        .format("mongodb")
        .option("connection.uri", cfg.mongo.connectionStr)
        .option("database", BronzeDb.Name)
        .option("collection", BronzeDb.RawCollectionName)
        .load()

      println(s"GOT THIS MANY ROWS! ${raw.count()}")
