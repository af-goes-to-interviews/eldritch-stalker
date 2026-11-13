package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.devicerino.domain.DeviceType
import dev.eldritchstalker.devicerino.domain.DeviceType.*
import dev.eldritchstalker.pipeline.domain.DomainRejectionReason.*
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.*

object PayloadDomainValidator:

  def run(devicesCfgDf: DataFrame, messages: DataFrame): (DataFrame, DataFrame) =
    val joined = messages
      .join(devicesCfgDf, devicesCfgDf.col("id") === messages.col("device_id"), "left")
    val parsed = joined
      .withColumn("parsed_received_at", timestamp_millis(col("received_at")))
      .withColumn(
        "parsed_ts",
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
          .when(col("parsed_ts").isNull, UnparseableTimestamp.label)
          .when(tsOutOfRange, OutOfRangeTimestamp.label)
          .when(atLeastOneOorMeasurement, OutOfRangeMeasurement.label),
      )

    val valid = classified.filter(col("rejection_reason").isNull)
    val invalid = classified.filter(col("rejection_reason").isNotNull)

    (valid, invalid)

  private def tsOutOfRange =
    col("parsed_ts") < col("parsed_received_at") - expr("INTERVAL 10 year")
      || col("parsed_ts") > col("parsed_received_at") + expr("INTERVAL 5 minute")

  private def atLeastOneOorMeasurement =
    DeviceType.values.map(measurementOutOfRange).reduce(_ || _)

  private def measurementOutOfRange(dt: DeviceType) =
    col("device_type") === dt.toString && !col("measurement").between(
      dt.interval.minInc,
      dt.interval.maxInc,
    )
