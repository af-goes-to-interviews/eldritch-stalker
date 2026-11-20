package dev.eldritchstalker.pipeline.silver.integration.kit

import com.dimafeng.testcontainers.PostgreSQLContainer
import dev.eldritchstalker.pipeline.config.Postgresql
import dev.eldritchstalker.pipeline.domain.SilverDb

import java.sql.Connection
import java.sql.DriverManager
import scala.util.Using

object Pg:
  val CreateInstructions: String = """CREATE SCHEMA silver;
                                     |CREATE EXTENSION IF NOT EXISTS postgis;
                                     |
                                     |CREATE TABLE silver.devices (
                                     |    device_id text PRIMARY KEY,
                                     |    device_type text NOT NULL,
                                     |    tz text NOT NULL,
                                     |    location GEOMETRY(POINT, 4326) NOT NULL
                                     |)
                                     |;
                                     |
                                     |CREATE TABLE silver.measurements (
                                     |    batch_id bigint NOT NULL,
                                     |    device_id text NOT NULL,
                                     |    seq bigint NOT NULL,
                                     |    ingestion_ts timestamptz NOT NULL,
                                     |    event_ts timestamptz NOT NULL,
                                     |    measurement numeric NOT NULL,
                                     |    is_suspicious boolean NOT NULL,
                                     |
                                     |    CONSTRAINT pk_measurements PRIMARY KEY (device_id, seq)
                                     |)
                                     |;
                                     |
                                     |CREATE TABLE silver.staging_measurements (
                                     |    batch_id bigint NOT NULL,
                                     |    device_type text NOT NULL,
                                     |    device_id text NOT NULL,
                                     |    seq bigint NOT NULL,
                                     |    ingestion_ts timestamptz NOT NULL,
                                     |    event_ts timestamptz NOT NULL,
                                     |    tz text NOT NULL,
                                     |    measurement numeric NOT NULL,
                                     |    latitude DOUBLE PRECISION NOT NULL,
                                     |    longitude DOUBLE PRECISION NOT NULL,
                                     |    is_suspicious boolean NOT NULL
                                     |)
                                     |;
                                     |
                                     |""".stripMargin
class PgFixture(pg: PostgreSQLContainer):
  def cfg = Postgresql(pg.container.getUsername, pg.container.getPassword, pg.container.getJdbcUrl)

  def conn: Connection =
    DriverManager.getConnection(pg.container.getJdbcUrl, pg.container.getUsername, pg.container.getPassword)

  def executeSql(str: String): Boolean =
    Using.resource(conn): conn =>
      Using.resource(conn.createStatement()): stmt =>
        stmt.execute(str)

  def insertStaging(deviceId: String, seq: Long, measurement: Double): Int =
    Using.resource(conn): conn =>
      Using.resource(
        conn.prepareStatement(
          """INSERT INTO silver.staging_measurements(batch_id, device_type, device_id, seq, ingestion_ts, event_ts, tz, measurement, latitude, longitude, is_suspicious)
            |VALUES (-1, 'Temperature', ?, ?, NOW(), NOW(), 'UTC', ?, 1.33, 2.99, true)
            |""".stripMargin,
        ),
      ): stmt =>
        stmt.setString(1, deviceId)
        stmt.setLong(2, seq)
        stmt.setDouble(3, measurement)
        stmt.executeUpdate()

  def countRows(table: String): Long =
    Using.resource(conn): conn =>
      Using.resource(conn.createStatement()): stmt =>
        val rs = stmt.executeQuery(s"SELECT COUNT(*) FROM $table")
        rs.next()
        rs.getLong(1)

  def countSilverStagingRows: Long = countRows(SilverDb.StagingMeasurementsTbl)
  def countSilverRows: Long = countRows(SilverDb.MeasurementsTbl)
  def countSilverDevicesRows: Long = countRows(SilverDb.DevicesTbl)
