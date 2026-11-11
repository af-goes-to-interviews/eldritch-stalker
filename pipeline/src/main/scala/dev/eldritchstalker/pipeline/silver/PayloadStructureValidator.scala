package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.JsonSchemas
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.functions.{ col, from_json, udf }
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.{ DataFrame, Dataset, Row }

object PayloadStructureValidator:
  private val validatePayload: UDF1[String, String] = p => PayloadStructureValidatorUdf.run(p).map(_.label).orNull
  private val validatePayloadUdf = udf(validatePayload, DataTypes.StringType)

  def run(raw: DataFrame): (DataFrame, DataFrame) =
    val classified = raw.withColumn("rejection_reason", validatePayloadUdf(col("payload"))).cache()
    val invalid: DataFrame = classified.filter(col("rejection_reason").isNotNull)
    val withParsedPayload: DataFrame = classified
      .filter(col("rejection_reason").isNull)
      .withColumn("parsed", from_json(col("payload"), JsonSchemas.payloadSchema))
      .drop("rejection_reason")

    (withParsedPayload, invalid)
