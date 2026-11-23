package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Mongo
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.JsonSchemas
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

object RawHandler:
  def load(spark: SparkSession, cfg: Mongo, batchId: Long): DataFrame =
    spark.read
      .format("mongodb")
      .option("connection.uri", cfg.connectionStr)
      .option("database", BronzeDb.Name)
      .option("collection", BronzeDb.RawCollectionName)
      .option(
        "aggregation.pipeline",
        s"""{"$$match": {"batch_id": $batchId}}""",
      )
      .schema(JsonSchemas.msgSchema)
      .load()
