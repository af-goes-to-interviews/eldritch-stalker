package dev.eldritchstalker.pipeline.silver.kit

import dev.eldritchstalker.pipeline.domain.JsonSchemas
import munit.FunSuite
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession

import java.time.Instant

class BaseDfTestsSuite extends FunSuite:

  private val BatchId: Long = -1L

  protected lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "Etc/UTC")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  protected def toDevicesDf(json: String*): DataFrame =
    spark.read.schema(JsonSchemas.deviceCfgSchema).json(spark.sparkContext.parallelize(json))

  protected def toDf(json: String*): DataFrame =
    def toRow(receivedAt: Long, json: String) = Row("x", BatchId, "potato", receivedAt, json)

    val seed = Instant.now.toEpochMilli

    spark.createDataFrame(
      spark.sparkContext.parallelize(json.zipWithIndex.map((p, ts) => toRow(seed + ts, p)).toList),
      JsonSchemas.msgSchema,
    )

  protected def toDfWithSameReceivedAt(json: String*): DataFrame =
    def toRow(json: String) = Row("x", BatchId, "potato", 1L, json)

    spark.createDataFrame(spark.sparkContext.parallelize(json.map(j => toRow(j)).toList), JsonSchemas.msgSchema)
