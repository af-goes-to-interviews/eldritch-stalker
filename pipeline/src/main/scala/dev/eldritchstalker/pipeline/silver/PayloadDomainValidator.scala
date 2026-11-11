package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.DomainRejectionReason.UnknownDeviceId
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.*

object PayloadDomainValidator:

  def run(devicesCfgDf: DataFrame, messages: DataFrame): (DataFrame, DataFrame) =
    val joined = messages
      .join(devicesCfgDf, devicesCfgDf.col("id") === messages.col("parsed.device_id"), "left")
      .withColumn("rejection_reason", when(col("device_type").isNull, UnknownDeviceId.label))

    val valid = joined.filter(col("rejection_reason").isNull)
    val invalid = joined.filter(col("rejection_reason").isNotNull)

    (valid, invalid)
