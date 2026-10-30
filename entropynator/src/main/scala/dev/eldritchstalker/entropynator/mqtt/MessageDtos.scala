package dev.eldritchstalker.entropynator.mqtt

import upickle.ReadWriter

case class MessageDto(schema_version: Int, device_id: String, seq: Long, ts: String, measurement: Float)
    derives ReadWriter

case class MessageSummaryDto(
    device_id: String,
    seq: String,
    ts: String,
    expected_ts: String,
    outcome: String,
    reason: String = "",
) derives ReadWriter

case class SummaryDto(messages: List[MessageSummaryDto]) derives ReadWriter
