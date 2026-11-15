package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Mongo
import dev.eldritchstalker.pipeline.domain.{ BronzeDb, JsonSchemas }
import org.apache.spark.sql.{ DataFrame, SparkSession }

object RawHandler:
  def load(spark: SparkSession, mongo: Mongo): DataFrame =
    spark.read
      .format("mongodb")
      .option("connection.uri", mongo.connectionStr)
      .option("database", BronzeDb.Name)
      .option("collection", BronzeDb.RawCollectionName)
      .option(
        "aggregation.pipeline",
        """{"$match": {"batch_id": -1}}""",
      ) // TODO: replace -1 with batchId from Airflow
      .schema(JsonSchemas.msgSchema)
      .load()
