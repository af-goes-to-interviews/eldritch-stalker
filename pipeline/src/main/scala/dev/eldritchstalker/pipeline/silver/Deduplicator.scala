package dev.eldritchstalker.pipeline.silver

import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, row_number}

object Deduplicator:
  def run(df: DataFrame): DataFrame =
    val windowSpec = Window.partitionBy("parsed.device_id", "parsed.seq").orderBy("received_at", "payload")

    df.withColumn("rn", row_number().over(windowSpec)).filter(col("rn") === 1).drop("rn")
