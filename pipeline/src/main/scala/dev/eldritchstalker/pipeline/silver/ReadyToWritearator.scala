package dev.eldritchstalker.pipeline.silver

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.*

object ReadyToWritearator:
  def run(df: DataFrame): DataFrame =
    df.select(
      col("batch_id"),
      col("device_type"),
      col("device_id"),
      col("seq"),
      col("ingestion_ts"),
      col("event_ts"),
      col("tz"),
      col("measurement"),
    )
