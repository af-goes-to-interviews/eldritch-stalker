package dev.eldritchstalker.pipeline.domain

import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType

object JsonSchemas:

  val msgSchema = StructType(
    Seq(
      StructField("_id", StringType, nullable = false),
      StructField("batch_id", LongType, nullable = false),
      StructField("topic", StringType, nullable = false),
      StructField("received_at", LongType, nullable = false),
      StructField("payload", StringType, nullable = true),
    ),
  )

  val payloadSchema = StructType(
    Seq(
      StructField("schema_version", IntegerType, nullable = false),
      StructField("device_id", StringType, nullable = false),
      StructField("seq", LongType, nullable = false),
      StructField("ts", StringType, nullable = false),
      StructField("measurement", FloatType, nullable = false),
    ),
  )

  val deviceCfgSchema = StructType(
    Seq(
      StructField("device_type", StringType),
      StructField("id", StringType),
      StructField("latitude", DoubleType),
      StructField("longitude", DoubleType),
      StructField("tz", StringType),
    ),
  )
