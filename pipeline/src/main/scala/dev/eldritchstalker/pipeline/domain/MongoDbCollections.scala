package dev.eldritchstalker.pipeline.domain

object BronzeDb:
  val Name: String = "bronze"
  val RawCollectionName: String = "raw_messages"

object AuditDb:
  val Name: String = "audit"
  val IngestionCollectionName: String = "ingestion_audit"
  val TransformationCollectionName: String = "transformation_audit"

object DlqDb:
  val Name: String = "dlq"
  val RejectedCollectionName: String = "rejected"
