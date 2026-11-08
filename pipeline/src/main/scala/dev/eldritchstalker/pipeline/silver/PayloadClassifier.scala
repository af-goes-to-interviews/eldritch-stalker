package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.JsonSchemas
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.functions.{col, from_json, udf}
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.{DataFrame, Dataset, Row}

object PayloadClassifier:
  private val validatePayload: UDF1[String, String] = p => PayloadValidator.run(p).map(_.label).orNull
  private val validatePayloadUdf = udf(validatePayload, DataTypes.StringType)

  def run(raw: DataFrame): (DataFrame, Dataset[Row]) =
    val classified = raw.withColumn("rejection_reason", validatePayloadUdf(col("payload"))).cache()
    val invalid = classified.filter(col("rejection_reason").isNotNull)
    val withParsedPayload = classified
      .filter(col("rejection_reason").isNull)
      .withColumn("parsed", from_json(col("payload"), JsonSchemas.payloadSchema))
      .drop("rejection_reason")
    // TODO: add alias to payload -> raw_payload? or raw_json
    (withParsedPayload, invalid)
