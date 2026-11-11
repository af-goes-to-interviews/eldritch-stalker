package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.DomainRejectionReason.*
import dev.eldritchstalker.pipeline.silver.kit.BaseDfTestsSuite

class PayloadDomainValidatorTestsSuite extends BaseDfTestsSuite:
  test("Payload domain validator - one row with everything OK - valid"):
    val (df, _) = PayloadStructureValidator.run(
      toDf("""{"schema_version": 1, "device_id": "device-t02b7", "seq": 1, "ts": 1794417358, "measurement": 23}"""),
    )

    val (valid, invalid) = PayloadDomainValidator.run(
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

  test("Payload domain validator - one row with made-up device ID - UNKNOWN_DEVICE_ID rejection reason"):
    val (df, _) = PayloadStructureValidator.run(
      toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 123}"""),
    )
    val (valid, invalid) = PayloadDomainValidator.run(
      toDevicesDf(
        """{"id": "device-t01a3", "device_type" : "Temperature", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"}""",
      ),
      df,
    )

    assert(valid.isEmpty)
    assertEquals(invalid.count(), 1L)
    assertEquals(invalid.select("rejection_reason").first().getAs[String](0), UnknownDeviceId.label)
