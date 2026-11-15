package dev.eldritchstalker.pipeline.silver.kit

import org.apache.spark.sql.DataFrame

case class ValidationResult(valid: DataFrame, invalid: DataFrame)
