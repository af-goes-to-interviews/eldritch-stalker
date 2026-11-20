package dev.eldritchstalker.pipeline.silver

import dev.eldritchstalker.pipeline.config.Postgresql
import dev.eldritchstalker.pipeline.domain.SilverDb
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col

import java.sql.DriverManager
import scala.util.Using

object StagingHandler:
  private val InsertIntoDevicesQuery = s"""INSERT INTO ${SilverDb.DevicesTbl} (
                                          |  device_id,
                                          |  device_type,
                                          |  tz,
                                          |  location
                                          |)
                                          |SELECT DISTINCT ON (device_id)
                                          |  device_id,
                                          |  device_type,
                                          |  tz,
                                          |  ST_SetSRID(ST_MakePoint(longitude, latitude), 4326)
                                          |FROM ${SilverDb.StagingMeasurementsTbl}
                                          |ORDER BY device_id
                                          |ON CONFLICT (device_id) DO NOTHING
                                          |""".stripMargin

  private val InsertIntoMeasurementsQuery = s"""
                                               |INSERT INTO ${SilverDb.MeasurementsTbl} (
                                               |  batch_id,
                                               |  device_id,
                                               |  seq,
                                               |  ingestion_ts,
                                               |  event_ts,
                                               |  measurement,
                                               |  is_suspicious
                                               |)
                                               |SELECT DISTINCT ON (device_id, seq)
                                               |  batch_id,
                                               |  device_id,
                                               |  seq,
                                               |  ingestion_ts,
                                               |  event_ts,
                                               |  measurement,
                                               |  is_suspicious
                                               |FROM ${SilverDb.StagingMeasurementsTbl}
                                               |ORDER BY device_id, seq, ingestion_ts
                                               |ON CONFLICT (device_id, seq) DO NOTHING
                                               |""".stripMargin.stripMargin
  private val TruncateStagingQuery = s"TRUNCATE ${SilverDb.StagingMeasurementsTbl}"

  def save(cfg: Postgresql, df: DataFrame): Unit =
    df.select(
      col("batch_id"),
      col("device_type"),
      col("device_id"),
      col("seq"),
      col("ingestion_ts"),
      col("event_ts"),
      col("tz"),
      col("measurement"),
      col("latitude"),
      col("longitude"),
      col("is_suspicious"),
    ).write
      .format("jdbc")
      .option("url", cfg.url)
      .option("dbtable", SilverDb.StagingMeasurementsTbl)
      .option("user", cfg.username)
      .option("password", cfg.password)
      .option("driver", "org.postgresql.Driver")
      .mode("append")
      .save()

  def merge(postgresql: Postgresql): Unit =
    Using.resource(DriverManager.getConnection(postgresql.url, postgresql.username, postgresql.password)): connection =>
      connection.setAutoCommit(false)

      try
        Using.resource(connection.createStatement()): stmt =>
          stmt.executeUpdate(InsertIntoDevicesQuery)
          stmt.executeUpdate(InsertIntoMeasurementsQuery)
          stmt.executeUpdate(TruncateStagingQuery)

          connection.commit()
      catch
        case e: Exception =>
          try connection.rollback()
          catch case rollbackE: Exception => e.addSuppressed(rollbackE)
          throw e
