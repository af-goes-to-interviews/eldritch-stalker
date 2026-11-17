package dev.eldritchstalker.pipeline.silver

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.functions.row_number

object Deduplicator:
  def run(df: DataFrame): DataFrame =
    val windowSpec = Window.partitionBy("device_id", "seq").orderBy("received_at", "payload")

    df.withColumn("rn", row_number().over(windowSpec)).filter(col("rn") === 1).drop("rn").cache()
