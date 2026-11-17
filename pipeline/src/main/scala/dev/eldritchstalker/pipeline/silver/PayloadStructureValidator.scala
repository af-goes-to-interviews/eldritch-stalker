package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.JsonSchemas
import dev.eldritchstalker.pipeline.silver.kit.ValidationResult
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.functions.current_timestamp
import org.apache.spark.sql.functions.from_json
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.types.DataTypes

object PayloadStructureValidator:
  private val validatePayload: UDF1[String, String] = p => PayloadStructureValidatorUdf.run(p).map(_.label).orNull
  private val validatePayloadUdf = udf(validatePayload, DataTypes.StringType)

  def run(raw: DataFrame): ValidationResult =
    val classified = raw.withColumn("rejection_reason", validatePayloadUdf(col("payload"))).cache()
    val invalid = classified.filter(col("rejection_reason").isNotNull)
    val withParsedPayload = classified
      .filter(col("rejection_reason").isNull)
      .withColumn("parsed", from_json(col("payload"), JsonSchemas.payloadSchema))
      .drop("rejection_reason")
    val cleaned = withParsedPayload.select(
      col("topic"),
      col("received_at"),
      col("batch_id"),
      col("parsed.device_id").as("device_id"),
      col("parsed.seq").as("seq"),
      col("parsed.ts").as("ts"),
      col("parsed.measurement").as("measurement"),
      col("payload"),
      col("_id"),
    )

    ValidationResult(cleaned, invalid.withColumn("rejected_at", current_timestamp()))
