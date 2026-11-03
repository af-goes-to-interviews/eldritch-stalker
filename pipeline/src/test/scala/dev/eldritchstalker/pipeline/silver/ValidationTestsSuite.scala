package dev.eldritchstalker.pipeline.silver

import munit.FunSuite
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.classic.DataFrame

class ValidationTestsSuite extends FunSuite:

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private def toDf(json: String*): DataFrame =
    import spark.implicits.*
//    spark.read.schema(schema).json(spark.createDataset(Seq(json))(Encoders.STRING))
    spark.read.json(json.toDS())

  test("Valid raw message - marked valid"):
    assert(true)
