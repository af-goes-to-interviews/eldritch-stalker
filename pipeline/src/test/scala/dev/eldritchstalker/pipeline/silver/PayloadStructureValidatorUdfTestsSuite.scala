package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.RealityCheckRejectionReason.UnsupportedSchemaVersion
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.*
import munit.FunSuite

class PayloadStructureValidatorUdfTestsSuite extends FunSuite:
  test("Payload structure UDF - null - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run(null), Some(MalformedPayload))

  test("Payload structure UDF - empty string - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run(""), Some(MalformedPayload))

  test("Payload structure UDF - simple string - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("hello"), Some(MalformedPayload))

  test("Payload structure UDF - number - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("0"), Some(MalformedPayload))

  test("Payload structure UDF - array - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("[1]"), Some(MalformedPayload))

  test("Payload structure UDF - field with value - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run(""""hello": 123"""), Some(MalformedPayload))

  test("Payload structure UDF - object with one field, trailing gibberish - MALFORMED_PAYLOAD rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("""{"hello": 123}qwerty"""), Some(MalformedPayload))

  test("Payload structure UDF - object with fields but no schema_version - MISSING_SCHEMA_VERSION rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("""{"a": 1}"""), Some(MissingSchemaVersion))

  test("Payload structure UDF - object with schema_version set to null - NOT_SET_SCHEMA_VERSION rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("""{"schema_version": null}"""), Some(NotSetSchemaVersion))

  test(
    "Payload structure UDF - object with schema_version set to string/boolean/float/big int - WRONG_TYPE_SCHEMA_VERSION rejection reason",
  ):
    List(
      """{"schema_version": "potato"}""",
      """{"schema_version": false}""",
      """{"schema_version": 3.14}""",
      """{"schema_version": "3.14"}""",
      """{"schema_version": 2147483648}""",
      """{"schema_version": 99999999999999999999}""",
    )
      .foreach(payload =>
        assertEquals(PayloadStructureValidatorUdf.run(payload), Some(WrongTypeSchemaVersion), payload),
      )

  test(
    "Payload structure UDF - object with schema_version set to -1/0/999 - UNSUPPORTED_SCHEMA_VERSION rejection reason",
  ):
    List("""{"schema_version": -1}""", """{"schema_version": 0}""", """{"schema_version": 999}""")
      .foreach(payload =>
        assertEquals(PayloadStructureValidatorUdf.run(payload), Some(UnsupportedSchemaVersion), payload),
      )

  test("Payload structure UDF - object with schema_version, but no device_id - MISSING_DEVICE_ID rejection reason"):
    assertEquals(PayloadStructureValidatorUdf.run("""{"schema_version": 1}"""), Some(MissingDeviceId))

  test(
    "Payload structure UDF - object with device_id set to null/empty/whitespace - NOT_SET_DEVICE_ID rejection reason",
  ):
    List(
      """{"schema_version": 1, "device_id": null}""",
      """{"schema_version": 1, "device_id": ""}""",
      """{"schema_version": 1, "device_id": "   "}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(NotSetDeviceId), payload))

  test(
    "Payload structure UDF - object with device_id set to int/boolean/float - WRONG_TYPE_DEVICE_ID rejection reason",
  ):
    List(
      """{"schema_version": 1, "device_id": true}""",
      """{"schema_version": 1, "device_id": 3.14}""",
      """{"schema_version": 1, "device_id": 2}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(WrongTypeDeviceId), payload))

  test(
    "Payload structure UDF - object with schema_version and device_id, but no seq - MISSING_SEQUENCE rejection reason",
  ):
    assertEquals(
      PayloadStructureValidatorUdf.run("""{"schema_version": 1, "device_id": "test"}"""),
      Some(MissingSequence),
    )

  test("Payload structure UDF - object with seq set to null - NOT_SET_SEQUENCE rejection reason"):
    assertEquals(
      PayloadStructureValidatorUdf.run("""{"schema_version": 1, "device_id": "test", "seq": null}"""),
      Some(NotSetSequence),
    )

  test(
    "Payload structure UDF - object with seq set to string/boolean/float/big int - WRONG_TYPE_SEQUENCE rejection reason",
  ):
    List(
      """{"schema_version": 1, "device_id": "test", "seq": "potato"}""",
      """{"schema_version": 1, "device_id": "test", "seq": false}""",
      """{"schema_version": 1, "device_id": "test", "seq": 3.14}""",
      """{"schema_version": 1, "device_id": "test", "seq": "3.14"}""",
      """{"schema_version": 1, "device_id": "test", "seq": 9223372036854775808}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(WrongTypeSequence), payload))

  test(
    "Payload structure UDF - object with schema_version, device_id, and seq, but no ts - MISSING_TIMESTAMP rejection reason",
  ):
    assertEquals(
      PayloadStructureValidatorUdf.run("""{"schema_version": 1, "device_id": "test", "seq": 1}"""),
      Some(MissingTimestamp),
    )

  test("Payload structure UDF - object with ts set to null/empty/whitespace - NOT_SET_TIMESTAMP rejection reason"):
    List(
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": "   "}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": ""}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": null}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(NotSetTimestamp), payload))

  test(
    "Payload structure UDF - object with ts set to boolean/float - WRONG_TYPE_TIMESTAMP rejection reason",
  ):
    List(
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": true}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 3.14}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 9223372036854775808}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(WrongTypeTimestamp), payload))

  test(
    "Payload structure UDF - object with schema_version, device_id, seq, and ts, but no measurement - MISSING_MEASUREMENT rejection reason",
  ):
    assertEquals(
      PayloadStructureValidatorUdf.run("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1}"""),
      Some(MissingMeasurement),
    )
  test(
    "Payload structure UDF - object with measurement set to null - NOT_SET_MEASUREMENT rejection reason",
  ):
    assertEquals(
      PayloadStructureValidatorUdf.run(
        """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": null}""",
      ),
      Some(NotSetMeasurement),
    )

  test(
    "Payload structure UDF - object with measurement set to boolean/string - WRONG_TYPE_MEASUREMENT rejection reason",
  ):
    List(
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": false}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": "potato"}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(WrongTypeMeasurement), payload))

  test(
    "Payload structure UDF - object with multiple defects - order of validation: schema_version, device_id, seq, ts, measurement",
  ):
    List(
      ("""{"schema_version": 1, "device_id": 123, "seq": 1, "ts": 1, "measurement": 1}""", WrongTypeDeviceId),
      (
        """{"schema_version": -999, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
        UnsupportedSchemaVersion,
      ),
      ("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": null, "measurement": 1}""", NotSetTimestamp),
      ("""{"schema_version": 1, "device_id": "test", "ts": 1, "measurement": 1}""", MissingSequence),
      (
        """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": "potato"}""",
        WrongTypeMeasurement,
      ),
    )
      .foreach((payload, reason) => assertEquals(PayloadStructureValidatorUdf.run(payload), Some(reason), payload))

  test("Payload structure UDF - object with everything - no rejection reason"):
    List(
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
      """{"schema_version": 1, "device_id": "test", "seq": 9223372036854775807, "ts": 9223372036854775807, "measurement": 1}""",
    )
      .foreach(payload => assertEquals(PayloadStructureValidatorUdf.run(payload), None, payload))
