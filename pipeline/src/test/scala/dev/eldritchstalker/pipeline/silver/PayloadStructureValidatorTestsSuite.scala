package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.{MalformedPayload, WrongTypeMeasurement}
import dev.eldritchstalker.pipeline.silver.kit.BaseDfTestsSuite
import org.apache.spark.sql.functions.col

class PayloadStructureValidatorTestsSuite extends BaseDfTestsSuite:

  test("Payload structure validator - mix of valid and invalid payloads - sizes of resulting DFs match"):
    val (valid, invalid) = PayloadStructureValidator.run(
      toDf(
        """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
        "",
        null,
        """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": "potato"}""",
      ),
    )

    assertEquals(valid.count(), 1L, "valid count")
    assertEquals(invalid.count(), 3L, "invalid count")
    assertEquals(
      invalid.select("rejection_reason").collect().map(_.getString(0)).toSeq.sorted,
      Seq(MalformedPayload.label, MalformedPayload.label, WrongTypeMeasurement.label).sorted,
    )

  test("Payload structure validator - valid message - no payload field is null"):
    val (df, _) =
      PayloadStructureValidator.run(toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}"""))
    val parsed = df.select("parsed")
    val anyNull = parsed.columns.map(c => col(c).isNull).reduce(_ || _)

    assertEquals(parsed.filter(anyNull).count(), 0L)

  test("Payload structure validator - two valid payloads, one with ts Long, one with ts String - parsed ts should be the same"):
    val (dfLong, _) = PayloadStructureValidator.run(
      toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1793795581, "measurement": 1.5}"""),
    )
    val (dfStr, _) = PayloadStructureValidator.run(
      toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": "1793795581", "measurement": 1.5}"""),
    )

    assertEquals(dfLong.filter(dfLong.col("parsed.ts").isNotNull).count(), 1L)
    assertEquals(dfStr.filter(dfStr.col("parsed.ts").isNotNull).count(), 1L)

    val tsStr = dfStr.select("parsed.ts").first().getAs[String](0)
    val tsLong = dfLong.select("parsed.ts").first().getAs[String](0)

    assertEquals(tsLong, tsStr)
