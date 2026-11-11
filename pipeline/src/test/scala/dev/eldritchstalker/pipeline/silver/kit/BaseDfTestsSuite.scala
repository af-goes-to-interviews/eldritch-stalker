package dev.eldritchstalker.pipeline.silver.kit

import dev.eldritchstalker.pipeline.domain.JsonSchemas
import munit.FunSuite
import org.apache.spark.sql.{ DataFrame, Row, SparkSession }

class BaseDfTestsSuite extends FunSuite:

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  protected def toDevicesDf(json: String*): DataFrame =
    spark.read.schema(JsonSchemas.deviceCfgSchema).json(spark.sparkContext.parallelize(json))

  protected def toDf(json: String*): DataFrame =
    def toRow(receivedAt: Long, json: String) = Row(-1L, "potato", receivedAt, json)

    spark.createDataFrame(
      spark.sparkContext.parallelize(json.zipWithIndex.map((p, ts) => toRow(ts, p)).toList),
      JsonSchemas.msgSchema,
    )

  protected def toDfWithSameReceivedAt(json: String*): DataFrame =
    def toRow(json: String) = Row(-1L, "potato", 1L, json)

    spark.createDataFrame(spark.sparkContext.parallelize(json.map(j => toRow(j)).toList), JsonSchemas.msgSchema)
