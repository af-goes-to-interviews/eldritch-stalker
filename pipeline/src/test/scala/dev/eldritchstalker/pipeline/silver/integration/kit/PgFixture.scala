package dev.eldritchstalker.pipeline.silver.integration.kit

import com.dimafeng.testcontainers.PostgreSQLContainer
import dev.eldritchstalker.pipeline.config.Postgresql
import dev.eldritchstalker.pipeline.domain.SilverDb

import java.sql.Connection
import java.sql.DriverManager
import scala.util.Using

class PgFixture(pg: PostgreSQLContainer):
  def cfg = Postgresql(pg.container.getUsername, pg.container.getPassword, pg.container.getJdbcUrl)

  def conn: Connection =
    DriverManager.getConnection(pg.container.getJdbcUrl, pg.container.getUsername, pg.container.getPassword)

  def createSchema(): Unit =
    executeSql("CREATE EXTENSION IF NOT EXISTS postgis;")
    executeSql("CREATE SCHEMA silver; CREATE SCHEMA gold;")

    executeSql(String(getClass.getResourceAsStream("/V1__create_silver_tables.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/V2__create_gold_tables.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__device_cluster.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__refresh_anomaly_episode.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__hauntings.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__hotspots.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__data_freshness.sql").readAllBytes()))
    executeSql(String(getClass.getResourceAsStream("/R__device_monthly_summary.sql").readAllBytes()))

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
