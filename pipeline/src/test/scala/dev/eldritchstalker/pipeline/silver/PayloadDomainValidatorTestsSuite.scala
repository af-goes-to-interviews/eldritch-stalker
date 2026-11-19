package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.DomainRejectionReason.*
import dev.eldritchstalker.pipeline.silver.kit.BaseDfTestsSuite
import dev.eldritchstalker.pipeline.silver.kit.ValidationResult
import org.apache.spark.sql.functions.*

import java.time.Instant
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

class PayloadDomainValidatorTestsSuite extends BaseDfTestsSuite:

  test("One row with made-up device ID -> UNKNOWN_DEVICE_ID rejection reason"):
    val df = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 123}"""),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 1L)
    assertEquals(invalid.select("rejection_reason").first().getAs[String](0), UnknownDeviceId.label)

  test("One row with -1 and one with 0 seq -> OUT_OF_RANGE_SEQUENCE rejection reasons"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": -1, "ts": 1, "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 0, "ts": 1, "measurement": 123}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 2L)
    assertEquals(invalid.select("rejection_reason").collect().map(_.getString(0)).toSet, Set(OutOfRangeSequence.label))

  test("Rows with gibberish/just date/just time/local date time ts -> UNPARSEABLE_TIMESTAMP rejection reason"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "potato", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "2026-11-13", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 3, "ts": "11:11", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 4, "ts": "2026-11-12T23:30:36", "measurement": 123}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 4L)
    assertEquals(
      invalid.select("rejection_reason").collect().map(_.getAs[String](0)).toSet,
      Set(UnparseableTimestamp.label),
    )

  test("Rows with out of range (-10 years, +5 mins) ts -> OUT_OF_RANGE_TIMESTAMP rejection reason"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "1999-11-11T17:15:58Z", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "2030-11-11T17:15:58Z", "measurement": 123}""",
          s"""{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "${Instant.now
              .atZone(ZoneOffset.UTC)
              .minusYears(10)
              .toInstant
              .getEpochSecond - 1}", "measurement": 123}""",
          s"""{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "${Instant.now
              .plus(5, ChronoUnit.MINUTES)
              .getEpochSecond + 1}", "measurement": 123}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 4L)
    assertEquals(
      invalid.select("rejection_reason").collect().map(_.getAs[String](0)).toSet,
      Set(OutOfRangeTimestamp.label),
    )

  test("Rows with invalid measurements for all device types -> OUT_OF_RANGE_MEASUREMENT rejection reason"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "1794417358", "measurement": -41.99}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "1794417358", "measurement": -141.99}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 3, "ts": "1794417358", "measurement": 85.1}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 4, "ts": "1794417358", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 1, "ts": "1794417358", "measurement": 0.01}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 2, "ts": "1794417358", "measurement": 5.1}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 3, "ts": "1794417358", "measurement": -3}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 4, "ts": "1794417358", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 1, "ts": "1794417358", "measurement": 0}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 2, "ts": "1794417358", "measurement": 100.01}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 3, "ts": "1794417358", "measurement": -3}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 4, "ts": "1794417358", "measurement": 123}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 1, "ts": "1794417358", "measurement": 19.99}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 2, "ts": "1794417358", "measurement": 120.01}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 3, "ts": "1794417358", "measurement": -3}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 4, "ts": "1794417358", "measurement": 999}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 1, "ts": "1794417358", "measurement": 9.99}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 2, "ts": "1794417358", "measurement": 2000001}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 3, "ts": "1794417358", "measurement": 2}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 4, "ts": "1794417358", "measurement": 3981238}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a4", "device_type" : "GeigerCounter", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a5", "device_type" : "ElectromagneticField", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a6", "device_type" : "Sound", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a7", "device_type" : "Ion", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 20L)
    assertEquals(
      invalid.select("rejection_reason").collect().map(_.getAs[String](0)).toSet,
      Set(OutOfRangeMeasurement.label),
    )

  test("One row with everything OK -> valid"):
    val df = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": 1794417358, "measurement": 23}"""),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
        """{"device_type": "Temperature", "id": "device-t04d2", "longitude": -73.9625, "latitude": 40.8075, "tz": "America/New_York"}""",
        """{"device_type": "Temperature", "id": "device-t05e8", "longitude": -74.0066, "latitude": 40.7195, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")

    val row = valid.first()
    assertEquals(row.getAs[Double]("longitude"), -73.9855, "longitude")
    assertEquals(row.getAs[Double]("latitude"), 40.7580, "latitude")
    assertEquals(row.getAs[String]("tz"), "America/New_York", "tz")
    assertEquals(row.getAs[Long]("seq"), 1L, "seq")
    assertEquals(row.getAs[Float]("measurement"), 23f, "measurement")
    assertEquals(row.getAs[Boolean]("is_suspicious"), false, "is_suspicious")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794417358L, "parsed ts")

  test("One row with long ts -> accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": 1794417358, "measurement": 23}"""),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794417358L, "parsed ts")

  test("One row with string ts (unix seconds) -> accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": "1794417358", "measurement": 23}"""),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794417358L, "parsed ts")

  test("One row with string ts (timestamp with Z) -> accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": "2026-11-11T17:15:58Z", "measurement": 23}""",
        ),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794417358L, "parsed ts")

  test("One row with string ts (timestamp with offset) -> accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": "2026-11-11T12:15:58-05:00", "measurement": 23}""",
        ),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794417358L, "parsed ts")

  test("One row with string ts (timestamp with offset - midnight crossing) -> accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": "2026-11-12T01:00:00+05:00", "measurement": 23}""",
        ),
      )
      .valid

    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"device_type": "Temperature", "id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 1L, "size")
    assertEquals(valid.select(unix_seconds(col("event_ts"))).first().getLong(0), 1794427200L, "parsed ts")

  test("Rows with valid measurements for all device types -> all accepted"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "1794417358", "measurement": -40}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "1794417358", "measurement": 85}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 3, "ts": "1794417358", "measurement": -39.99}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 4, "ts": "1794417358", "measurement": 84.99}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 1, "ts": "1794417358", "measurement": 0.02}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 2, "ts": "1794417358", "measurement": 5}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 3, "ts": "1794417358", "measurement": 0.021}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 4, "ts": "1794417358", "measurement": 4.99}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 1, "ts": "1794417358", "measurement": 0.01}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 2, "ts": "1794417358", "measurement": 100}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 3, "ts": "1794417358", "measurement": 0.011}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 4, "ts": "1794417358", "measurement": 99.99}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 1, "ts": "1794417358", "measurement": 20}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 2, "ts": "1794417358", "measurement": 120}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 3, "ts": "1794417358", "measurement": 20.01}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 4, "ts": "1794417358", "measurement": 119.99}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 1, "ts": "1794417358", "measurement": 10}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 2, "ts": "1794417358", "measurement": 2000000}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 3, "ts": "1794417358", "measurement": 10.01}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 4, "ts": "1794417358", "measurement": 1999999.99}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a4", "device_type" : "GeigerCounter", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a5", "device_type" : "ElectromagneticField", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a6", "device_type" : "Sound", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a7", "device_type" : "Ion", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 20L)

  test("Rows with very high measurements for all device types -> all accepted, marked suspicious"):
    val df = PayloadStructureValidator
      .run(
        toDf(
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": "1794417358", "measurement": 80}""",
          """{"schema_version": 1, "device_id": "device-t01a3", "seq": 2, "ts": "1794417358", "measurement": 55}""",
          """{"schema_version": 1, "device_id": "device-t01a4", "seq": 1, "ts": "1794417358", "measurement": 3.8}""",
          """{"schema_version": 1, "device_id": "device-t01a5", "seq": 1, "ts": "1794417358", "measurement": 90}""",
          """{"schema_version": 1, "device_id": "device-t01a6", "seq": 1, "ts": "1794417358", "measurement": 100}""",
          """{"schema_version": 1, "device_id": "device-t01a7", "seq": 4, "ts": "1794417358", "measurement": 1999999.99}""",
        ),
      )
      .valid
    val ValidationResult(valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a4", "device_type" : "GeigerCounter", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a5", "device_type" : "ElectromagneticField", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a6", "device_type" : "Sound", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
        """{"id": "device-t01a7", "device_type" : "Ion", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(invalid.isEmpty)
    assertEquals(valid.count(), 6L)
    assertEquals(valid.select("is_suspicious").collect().map(_.getAs[Boolean](0)).toSet, Set(true))
