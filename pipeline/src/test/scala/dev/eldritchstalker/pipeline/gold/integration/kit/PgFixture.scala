package dev.eldritchstalker.pipeline.gold.integration.kit

import com.dimafeng.testcontainers.PostgreSQLContainer
import dev.eldritchstalker.pipeline.config.Postgresql

import java.sql.Connection
import java.sql.DriverManager
import java.sql.Timestamp
import java.time.Instant
import scala.collection.mutable.ArrayBuffer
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

  def insertMeasurements(measurements: Seq[Measurement]): Unit =
    Using
      .Manager: use =>
        val stmt =
          use(conn.prepareStatement("""INSERT INTO silver.measurements
                                      |(device_id, batch_id, seq, is_suspicious, event_ts, ingestion_ts, measurement)
                                      |VALUES
                                      |(?, ?, ?, ?, ?, ?, 2.5)""".stripMargin))
        measurements.foreach: m =>
          stmt.setString(1, m.deviceId)
          stmt.setLong(2, m.batchId)
          stmt.setLong(3, m.seq)
          stmt.setBoolean(4, m.is_sus)
          stmt.setTimestamp(5, Timestamp.from(m.eventTs))
          stmt.setTimestamp(6, Timestamp.from(m.ingestionTs))

          stmt.executeUpdate()
      .get

  def insertStagings(recs: Seq[StagingRecord]): Unit =
    Using
      .Manager: use =>
        val stmt = use(
          conn.prepareStatement(
            """INSERT INTO silver.staging_measurements(batch_id, device_type, device_id, seq, ingestion_ts, event_ts, tz, measurement, latitude, longitude, is_suspicious)
              |VALUES (?, ?, ?, ?, ?, ?, 'UTC', 5.5, ?, ?, ?)
              |""".stripMargin,
          ),
        )
        recs.foreach: rec =>
          stmt.setLong(1, rec.batchId)
          stmt.setString(2, rec.deviceType)
          stmt.setString(3, rec.deviceId)
          stmt.setLong(4, rec.seq)
          stmt.setTimestamp(5, Timestamp.from(rec.ingestionTs))
          stmt.setTimestamp(6, Timestamp.from(rec.eventTs))
          stmt.setDouble(7, rec.lat)
          stmt.setDouble(8, rec.lon)
          stmt.setBoolean(9, rec.is_sus)

          stmt.executeUpdate()
      .get

  def insertDevices(devices: Seq[Device]): Unit =
    Using
      .Manager: use =>
        val stmt =
          use(conn.prepareStatement("""INSERT INTO silver.devices (device_id, device_type, tz, location)
                                      |VALUES (?, ?, 'Narnia', ST_SetSRID(ST_MakePoint(?, ?), 4326))""".stripMargin))

        devices.foreach: d =>
          stmt.setString(1, d.id)
          stmt.setString(2, d.typ)
          stmt.setDouble(3, d.lon)
          stmt.setDouble(4, d.lat)

          stmt.executeUpdate()
      .get

  def insertAnomalies(anomalies: Seq[AnomalyEpisode]): Unit =
    Using
      .Manager: use =>
        val stmt = use(
          conn.prepareStatement("""INSERT INTO gold.anomaly_episodes (device_id, seq_start, seq_end, ts_start, ts_end) 
                                  |VALUES (?, ?, ?, ?, ?)""".stripMargin),
        )

        anomalies.foreach: a =>
          stmt.setString(1, a.deviceId)
          stmt.setLong(2, a.seqStart)
          stmt.setLong(3, a.seqStart)
          stmt.setTimestamp(4, Timestamp.from(a.tsStart))
          stmt.setTimestamp(5, Timestamp.from(a.tsEnd))

          stmt.executeUpdate()
      .get

  def findAnomalyEpisodes: ArrayBuffer[AnomalyEpisode] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT * FROM gold.anomaly_episodes order by ts_start"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[AnomalyEpisode]

        while rs.next() do
          result +=
            AnomalyEpisode(
              rs.getString("device_id"),
              rs.getLong("seq_start"),
              rs.getLong("seq_end"),
              rs.getTimestamp("ts_start").toInstant,
              rs.getTimestamp("ts_end").toInstant,
            )
        result
      .get

  def findDeviceClusters: ArrayBuffer[(String, String)] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT device_id, cluster_id FROM gold.device_cluster"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[(String, String)]

        while rs.next() do result += ((rs.getString("device_id"), rs.getString("cluster_id")))

        result
      .get

  def findHauntings: ArrayBuffer[Haunting] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT * FROM gold.hauntings order by aprox_ts_start"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[Haunting]

        while rs.next() do
          result += Haunting(
            rs.getString("cluster_id"),
            rs.getString("devices"),
            rs.getTimestamp("aprox_ts_start").toInstant,
            rs.getTimestamp("aprox_ts_end").toInstant,
          )

        result
      .get

  def findHotspots: ArrayBuffer[Hotspot] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT * FROM gold.hotspots order by last_day"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[Hotspot]

        while rs.next() do
          result += Hotspot(
            rs.getString("cluster_id"),
            rs.getString("devices"),
            rs.getTimestamp("last_day").toInstant,
            rs.getInt("cnt_hauntings"),
          )

        result
      .get

  def findDataFreshness: ArrayBuffer[DataFreshness] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT * FROM gold.data_freshness ORDER BY device_id"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[DataFreshness]

        while rs.next() do
          result += DataFreshness(
            rs.getString("device_id"),
            rs.getString("device_type"),
            rs.getString("status"),
            rs.getInt("count_measurements"),
          )

        result
      .get

  def findDeviceMonthlySummary: ArrayBuffer[DeviceMonthlySummary] =
    Using
      .Manager: use =>
        val stmt = use(conn.prepareStatement("SELECT * FROM gold.device_monthly_summary ORDER BY device_id, month DESC"))
        val rs = use(stmt.executeQuery())
        val result = ArrayBuffer.empty[DeviceMonthlySummary]

        while rs.next() do
          result += DeviceMonthlySummary(
            rs.getString("device_id"),
            rs.getString("month"),
            rs.getInt("prev_cnt_sus"),
            rs.getInt("prev_cnt_total"),
            rs.getDouble("prev_pct_sus"),
            rs.getInt("cnt_sus"),
            rs.getInt("cnt_total"),
            rs.getDouble("pct_sus"),
          )
        result
      .get

  def executeSql(str: String): Boolean =
    Using.resource(conn): conn =>
      Using.resource(conn.createStatement()): stmt =>
        stmt.execute(str)

case class Device(id: String, typ: String, lat: Double, lon: Double)

case class Measurement(
    deviceId: String,
    batchId: Long,
    seq: Long,
    is_sus: Boolean,
    eventTs: Instant,
    ingestionTs: Instant,
)

case class AnomalyEpisode(deviceId: String, seqStart: Long, seqEnd: Long, tsStart: Instant, tsEnd: Instant)
case class StagingRecord(
    deviceId: String,
    deviceType: String,
    batchId: Long,
    seq: Long,
    is_sus: Boolean,
    eventTs: Instant,
    ingestionTs: Instant,
    lat: Double,
    lon: Double,
)

case class Haunting(clusterId: String, devices: String, startTs: Instant, endTs: Instant)

case class Hotspot(clusterId: String, devices: String, lastDay: Instant, count: Int)

case class DataFreshness(deviceId: String, deviceType: String, status: String, countMeasurements: Int)

case class DeviceMonthlySummary(
    deviceId: String,
    month: String,
    prevSus: Int,
    prevTotal: Int,
    prevPctSus: Double,
    sus: Int,
    total: Int,
    pctSus: Double,
)
