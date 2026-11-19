package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.devicerino.domain.DeviceType
import dev.eldritchstalker.pipeline.domain.DomainRejectionReason.*
import dev.eldritchstalker.pipeline.silver.kit.ValidationResult
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.*

object PayloadDomainValidator:

  def run(devicesCfgDf: DataFrame, messages: DataFrame): ValidationResult =
    val joined = messages
      .join(devicesCfgDf, devicesCfgDf.col("id") === messages.col("device_id"), "left")
    val parsed = joined
      .withColumn("ingestion_ts", timestamp_millis(col("received_at")))
      .withColumn(
        "event_ts",
        coalesce(
          timestamp_seconds(expr("try_cast(ts as BIGINT)")),
          try_to_timestamp(col("ts"), lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        ),
      )
    val classified = parsed
      .withColumn(
        "rejection_reason",
        when(col("device_type").isNull, UnknownDeviceId.label)
          .when(col("seq") < 1, OutOfRangeSequence.label)
          .when(col("event_ts").isNull, UnparseableTimestamp.label)
          .when(tsOutOfRange, OutOfRangeTimestamp.label)
          .when(atLeastOneOorMeasurement, OutOfRangeMeasurement.label),
      )

    val valid = classified
      .filter(col("rejection_reason").isNull)
      .withColumn("is_suspicious", isSuspicious)
      .cache()
    val invalid = classified.filter(col("rejection_reason").isNotNull)

    ValidationResult(valid, invalid.withColumn("rejected_at", current_timestamp()))

  private def tsOutOfRange =
    col("event_ts") < col("ingestion_ts") - expr("INTERVAL 10 year")
      || col("event_ts") > col("ingestion_ts") + expr("INTERVAL 5 minute")

  private def atLeastOneOorMeasurement =
    DeviceType.values.map(measurementOutOfRange).reduce(_ || _)

  private def measurementOutOfRange(dt: DeviceType) =
    col("device_type") === dt.toString && !col("measurement").between(
      dt.interval.minInc,
      dt.interval.maxInc,
    )

  private def isSuspicious = DeviceType.values
    .map(dt => col("device_type") === dt.toString && col("measurement") > dt.upperQuartile)
    .reduce(_ || _)
