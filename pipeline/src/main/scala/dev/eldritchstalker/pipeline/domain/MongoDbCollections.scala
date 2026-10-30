package dev.eldritchstalker.pipeline.domain

object BronzeDb:
  val Name: String = "bronze"
  val RawCollectionName: String = "raw_messages"

object AuditDb:
  val Name: String = "audit"
  val IngestionCollectionName: String = "ingestion_audit"
