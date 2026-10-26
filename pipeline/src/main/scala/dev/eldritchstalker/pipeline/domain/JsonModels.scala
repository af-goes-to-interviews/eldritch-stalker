package dev.eldritchstalker.pipeline.domain

import upickle.ReadWriter

case class BronzeRecordDto(topic: String, batchId: Long, receivedAt: Long, payload: String )
    derives ReadWriter
