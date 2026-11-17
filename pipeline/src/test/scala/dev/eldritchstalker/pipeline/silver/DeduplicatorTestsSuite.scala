package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.silver.kit.BaseDfTestsSuite
import org.apache.spark.sql.functions.col

class DeduplicatorTestsSuite extends BaseDfTestsSuite:
  test("Msgs with same device_id and seq mixed with regular msgs -> only the earliest are kept"):
    val inputDf = toDf(
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 2, "measurement": 1}""",
      """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 3, "measurement": 1}""",
      """{"schema_version": 1, "device_id": "test", "seq": 2, "ts": 1, "measurement": 1}""",
      """{"schema_version": 1, "device_id": "test", "seq": 3, "ts": 1, "measurement": 1}""",
    )
    val valid = PayloadStructureValidator.run(inputDf).valid
    val result = Deduplicator.run(valid)

    assertEquals(result.count(), 3L, "size")

    val grouped = valid.groupBy("device_id", "seq").min("received_at")
    assertEquals(
      grouped
        .join(
          result,
          grouped("device_id") === result("device_id")
            && grouped("seq") === result("seq")
            && grouped("min(received_at)") === result("received_at"),
        )
        .count(),
      3L,
      "received_at",
    )

  test("Msgs with same device_id and seq and received_at -> ordered by payload"):
    def expectedCond(seq: Long, measurement: Float) =
      col("device_id") === "test" && col("seq") === seq &&
        col("measurement") === measurement

    val valid = PayloadStructureValidator
      .run(
        toDfWithSameReceivedAt(
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 23}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 52}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 93}""",
          """{"schema_version": 1, "device_id": "test", "seq": 2, "ts": 1, "measurement": 4}""",
          """{"schema_version": 1, "device_id": "test", "seq": 3, "ts": 1, "measurement": 5}""",
        ),
      )
      .valid
    val result = Deduplicator.run(valid)

    assertEquals(result.count(), 3L, "size")
    assertEquals(result.where(expectedCond(1L, 23f)).count(), 1L, "duplicated")
    assertEquals(result.where(expectedCond(2L, 4f)).count(), 1L, "unique 2")
    assertEquals(result.where(expectedCond(3L, 5f)).count(), 1L, "unique 3")

  test("Exact duplicates -> just one is kept"):
    val valid = PayloadStructureValidator
      .run(
        toDfWithSameReceivedAt(
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
          """{"schema_version": 1, "device_id": "test", "seq": 1, "ts": 1, "measurement": 1}""",
        ),
      )
      .valid
    val result = Deduplicator.run(valid)

    assertEquals(result.count(), 1L, "size")

  test("Msgs with same device_id and seq, two sets of duplicates -> the earliest are kep"):
    def expectedCond(deviceId: String, seq: Long, measurement: Float) =
      col("device_id") === deviceId && col("seq") === seq &&
        col("measurement") === measurement

    val valid = PayloadStructureValidator
      .run(
        toDfWithSameReceivedAt(
          """{"schema_version": 1, "device_id": "test1", "seq": 1, "ts": 1, "measurement": 123}""",
          """{"schema_version": 1, "device_id": "test1", "seq": 1, "ts": 1, "measurement": 52}""",
          """{"schema_version": 1, "device_id": "test1", "seq": 1, "ts": 1, "measurement": 93}""",
          """{"schema_version": 1, "device_id": "test2", "seq": 1, "ts": 1, "measurement": 98}""",
          """{"schema_version": 1, "device_id": "test2", "seq": 1, "ts": 1, "measurement": 23}""",
          """{"schema_version": 1, "device_id": "test2", "seq": 2, "ts": 1, "measurement": 120}""",
        ),
      )
      .valid
    val result = Deduplicator.run(valid)

    assertEquals(result.count(), 3L, "size")
    assertEquals(result.where(expectedCond("test1", 1L, 123f)).count(), 1L, "test1")
    assertEquals(result.where(expectedCond("test2", 1L, 23f)).count(), 1L, "test2/1")
    assertEquals(result.where(expectedCond("test2", 2L, 120f)).count(), 1L, "test2/2")
