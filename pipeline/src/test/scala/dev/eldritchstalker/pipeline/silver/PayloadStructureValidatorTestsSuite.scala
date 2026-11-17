package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MalformedPayload
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeMeasurement
import dev.eldritchstalker.pipeline.silver.kit.BaseDfTestsSuite
import dev.eldritchstalker.pipeline.silver.kit.ValidationResult
import org.apache.spark.sql.functions.col

class PayloadStructureValidatorTestsSuite extends BaseDfTestsSuite:

  test("Mix of valid and invalid payloads -> sizes of resulting DFs match"):
    val ValidationResult(valid, invalid) = PayloadStructureValidator.run(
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

  test("Valid message -> no payload field is null"):
    val df =
      PayloadStructureValidator
        .run(
          toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}"""),
        )
        .valid
    val anyNull = df.columns.map(c => col(c).isNull).reduce(_ || _)

    assertEquals(df.filter(anyNull).count(), 0L)

  test("Two valid payloads, one with ts Long, one with ts String -> parsed ts should be the same"):
    val dfLong = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1793795581, "measurement": 1.5}"""),
      )
      .valid
    val dfStr = PayloadStructureValidator
      .run(
        toDf("""{"schema_version": 1, "device_id": "test", "seq": 1, "ts": "1793795581", "measurement": 1.5}"""),
      )
      .valid

    assertEquals(dfLong.filter(dfLong.col("ts").isNotNull).count(), 1L)
    assertEquals(dfStr.filter(dfStr.col("ts").isNotNull).count(), 1L)

    val tsStr = dfStr.select("ts").first().getAs[String](0)
    val tsLong = dfLong.select("ts").first().getAs[String](0)

    assertEquals(tsLong, tsStr)
