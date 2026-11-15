package dev.eldritchstalker.pipeline.silver.kit

case class RunSummary(batchId: Long, countRaw: Long, countInvalidStructure: Long, countInvalidDomain: Long)
