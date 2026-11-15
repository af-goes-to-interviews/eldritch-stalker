package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Mongo
import dev.eldritchstalker.pipeline.domain.DlqDb
import org.apache.spark.sql.functions.*
import org.apache.spark.sql.{ DataFrame, SaveMode }

object RejectionHandler:
  def persistDlq(mongo: Mongo, structuralRejections: DataFrame, domainRejections: DataFrame): Unit =
    val df = structuralRejections
      .unionByName(domainRejections, allowMissingColumns = true)
      .select(
        col("_id").as("bronze_ref"),
        col("batch_id"),
        col("received_at"),
        col("rejected_at"),
        col("rejection_reason"),
      )
    df.write
      .format("mongodb")
      .mode(SaveMode.Append)
      .option("connection.uri", mongo.connectionStr)
      .option("database", DlqDb.Name)
      .option("collection", DlqDb.RejectedCollectionName)
      .option("operation_type", "replace")
      .save()
