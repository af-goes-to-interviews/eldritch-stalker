package dev.eldritchstalker.entropynator.mqtt

import upickle.ReadWriter

case class MessageJsonModel(schema_version: Int, device_id: String, seq: Long, ts: String, measurement: Float)
    derives ReadWriter

case class MessageSummaryJsonModel(
    device_id: String,
    seq: String,
    ts: String,
    expected_ts: String,
    outcome: String,
    reason: String = "",
) derives ReadWriter

case class SummaryJsonModel(messages: List[MessageSummaryJsonModel]) derives ReadWriter
