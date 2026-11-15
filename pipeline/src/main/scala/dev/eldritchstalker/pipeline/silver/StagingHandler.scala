package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Postgresql
import dev.eldritchstalker.pipeline.domain.SilverDb
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col

import java.sql.DriverManager
import scala.util.Using

object StagingHandler:
  def save(postgresql: Postgresql, df: DataFrame): Unit =
    df.select(
      col("batch_id"),
      col("device_type"),
      col("device_id"),
      col("seq"),
      col("ingestion_ts"),
      col("event_ts"),
      col("tz"),
      col("measurement"),
    ).write
      .format("jdbc")
      .option("url", postgresql.url)
      .option("dbtable", SilverDb.StagingMeasurementsTbl)
      .option("user", postgresql.username)
      .option("password", postgresql.password)
      .option("driver", "org.postgresql.Driver")
      .mode("append")
      .save()

  def merge(postgresql: Postgresql): Unit =
    Using.resource(DriverManager.getConnection(postgresql.url, postgresql.username, postgresql.password)): connection =>
      connection.setAutoCommit(false)

      try
        Using.resource(connection.createStatement()): stmt =>
          stmt.executeUpdate("""
            INSERT INTO silver.measurements (
              batch_id,
              device_type,
              device_id,
              seq,
              ingestion_ts,
              event_ts,
              tz,
              measurement
            )
            SELECT DISTINCT ON (device_id, seq)
              batch_id,
              device_type,
              device_id,
              seq,
              ingestion_ts,
              event_ts,
              tz,
              measurement
            FROM silver.staging_measurements
            ORDER BY device_id, seq, ingestion_ts 
            ON CONFLICT (device_id, seq) DO NOTHING
          """)
          stmt.executeUpdate(s"TRUNCATE ${SilverDb.StagingMeasurementsTbl}")

          connection.commit()
      catch
        case e: Exception =>
          try connection.rollback()
          catch case rollbackE: Exception => e.addSuppressed(rollbackE)
          throw e
