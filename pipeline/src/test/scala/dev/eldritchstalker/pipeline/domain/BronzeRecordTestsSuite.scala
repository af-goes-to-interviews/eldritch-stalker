package dev.eldritchstalker.pipeline.domain

import dev.eldritchstalker.pipeline.domain.BronzeRecordDto
import munit.FunSuite
import upickle.{read, write}

class BronzeRecordTestsSuite extends FunSuite:
  test("Bronze record with special characters"):
    val payload: String =
      "{\n  \"device-id\": \"aaa-ăăă-îîîî-âââ\",\n  \"ts\": \"  \\\"șșșșș\\\"  \",\n  \"measurement\": 21.50\n}"
    val record = BronzeRecordDto("topic", 1L, 3L, payload)

    assertEquals(read[BronzeRecordDto](write(record)), record)
    assertEquals(read[BronzeRecordDto](write(record)).payload, payload)
