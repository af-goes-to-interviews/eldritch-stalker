package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Mongo
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.JsonSchemas
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

object RawHandler:
  def load(spark: SparkSession, cfg: Mongo): DataFrame =
    spark.read
      .format("mongodb")
      .option("connection.uri", cfg.connectionStr)
      .option("database", BronzeDb.Name)
      .option("collection", BronzeDb.RawCollectionName)
      .option(
        "aggregation.pipeline",
        """{"$match": {"batch_id": -1}}""",
      ) // TODO: replace -1 with batchId from Airflow
      .schema(JsonSchemas.msgSchema)
      .load()
