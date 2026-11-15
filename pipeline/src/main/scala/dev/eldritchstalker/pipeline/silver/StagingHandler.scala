package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.config.Postgresql
import dev.eldritchstalker.pipeline.domain.SilverDb
import org.apache.spark.sql.DataFrame

import java.sql.DriverManager
import scala.util.Using

object StagingHandler extends LazyLogging:
  def save(postgresql: Postgresql, df: DataFrame): Unit =
    ReadyToWritearator
      .run(df)
      .write
      .format("jdbc")
      .option("url", postgresql.url)
      .option("dbtable", SilverDb.StagingMeasurementsTbl)
      .option("user", postgresql.username)
      .option("password", postgresql.password)
      .option("driver", "org.postgresql.Driver")
      .mode("append")
      .save()

  def merge(postgresql: Postgresql): Unit =
    logger.info("Starting stage merging")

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
          logger.info("Stage merging completed")
      catch
        case e: Exception =>
          try connection.rollback()
          catch case rollbackE: Exception => e.addSuppressed(rollbackE)
          logger.error("Could not complete step: transformation - staging merge", e)
          throw e
