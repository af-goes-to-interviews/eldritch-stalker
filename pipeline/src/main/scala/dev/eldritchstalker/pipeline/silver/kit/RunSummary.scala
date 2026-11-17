package dev.eldritchstalker.pipeline.silver.kit

case class RunSummary(batchId: Long, countRaw: Long, countInvalidStructure: Long, countInvalidDomain: Long):
  override def toString: String =
    s"batchId=$batchId, countRaw=$countRaw, countInvalidStructure=$countInvalidStructure, countInvalidDomain=$countInvalidDomain"
