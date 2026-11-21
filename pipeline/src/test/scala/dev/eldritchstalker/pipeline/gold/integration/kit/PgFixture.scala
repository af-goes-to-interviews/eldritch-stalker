package dev.eldritchstalker.pipeline.gold.integration.kit

import com.dimafeng.testcontainers.PostgreSQLContainer
import dev.eldritchstalker.pipeline.config.Postgresql

import java.sql.{ Connection, DriverManager, Timestamp }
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

  def executeSql(str: String): Boolean =
    Using.resource(conn): conn =>
      Using.resource(conn.createStatement()): stmt =>
        stmt.execute(str)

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
