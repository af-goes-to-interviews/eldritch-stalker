package dev.eldritchstalker.pipeline.gold.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.gold.integration.kit.Measurement
import dev.eldritchstalker.pipeline.gold.integration.kit.PgFixture
import munit.FunSuite
import org.testcontainers.utility.DockerImageName

import java.time.Instant
import java.time.temporal.ChronoUnit

class RefreshAnomalyEpisodesIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer

  private val tsPool = (1 to 10).map(i => ts(Instant.now.plus(i, ChronoUnit.SECONDS))).toList

  test("have 3 suspicious measurements for one device -> 1 anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 2, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 3, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 1)

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 3L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool.last, "ts end")

  test("have 3 suspicious measurements for one device + reprocess batch -> 1 anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 2, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 3, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 1)

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 3L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool.last, "ts end")

  test("have 2 suspicious measurements for one device -> no anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 3, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assert(db.findAnomalyEpisodes.isEmpty)

  test("have 5 suspicious and non (mixed, interrupting) measurements for one device -> no anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 2, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 3, false, tsPool(2), Instant.now),
          Measurement("d1", batchId, 4, true, tsPool(3), Instant.now),
          Measurement("d1", batchId, 5, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assert(db.findAnomalyEpisodes.isEmpty)

  test("have 4 suspicious measurements for one device, 2 in one batch and 2 in another -> one anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 5, true, tsPool(1), Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val secondBatchId = 2L

      db.insertMeasurements(
        Seq(
          Measurement("d1", secondBatchId, 9, true, tsPool(2), Instant.now),
          Measurement("d1", secondBatchId, 10, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($secondBatchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 1)

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 10L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool.last, "ts end")

  test("have 4 suspicious measurements for one device, 3 in one batch and 1 in another -> one anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 5, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 9, true, tsPool(2), Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val secondBatchId = 2L

      db.insertMeasurements(
        Seq(
          Measurement("d1", secondBatchId, 10, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($secondBatchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 1)

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 10L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool.last, "ts end")

  test("have 3 suspicious measurements for one device in one batch, and 1 normal in another batch -> one anomaly"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 5, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 9, true, tsPool(2), Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val secondBatchId = 2L

      db.insertMeasurements(
        Seq(
          Measurement("d1", secondBatchId, 10, false, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($secondBatchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 1)

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 9L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool(2), "ts end")

  test("have 3 suspicious, 1 normal, 3 suspicious measurements for one device -> two anomalies"):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 2, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 3, true, tsPool(3), Instant.now),
          Measurement("d1", batchId, 4, false, tsPool(4), Instant.now),
          Measurement("d1", batchId, 5, true, tsPool(5), Instant.now),
          Measurement("d1", batchId, 6, true, tsPool(6), Instant.now),
          Measurement("d1", batchId, 9, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 2, "size")

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 3L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool(3), "ts end")

      val ae2 = result.tail.head

      assertEquals(ae2.deviceId, "d1")
      assertEquals(ae2.seqStart, 5L, "seq start")
      assertEquals(ae2.seqEnd, 9L, "seq end")
      assertEquals(ae2.tsStart, tsPool(5), "ts start")
      assertEquals(ae2.tsEnd, tsPool.last, "ts end")

  test("""have 3 suspicious and 1 normal for one device, 2 suspicious for another device,
         |3 suspicious measurements for yet another device -> two anomalies""".stripMargin):
    withContainers: pg =>
      val batchId = 1L
      val db = PgFixture(pg)

      db.insertMeasurements(
        Seq(
          Measurement("d1", batchId, 1, true, tsPool.head, Instant.now),
          Measurement("d1", batchId, 2, true, tsPool(1), Instant.now),
          Measurement("d1", batchId, 3, true, tsPool(3), Instant.now),
          Measurement("d1", batchId, 4, false, tsPool(4), Instant.now),
          Measurement("d2", batchId, 5, true, tsPool(5), Instant.now),
          Measurement("d2", batchId, 6, true, tsPool(6), Instant.now),
          Measurement("d3", batchId, 9, true, tsPool(7), Instant.now),
          Measurement("d3", batchId, 11, true, tsPool(8), Instant.now),
          Measurement("d3", batchId, 13, true, tsPool.last, Instant.now),
        ),
      )

      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      val result = db.findAnomalyEpisodes
      assertEquals(result.size, 2, "size")

      val ae = result.head

      assertEquals(ae.deviceId, "d1")
      assertEquals(ae.seqStart, 1L, "seq start")
      assertEquals(ae.seqEnd, 3L, "seq end")
      assertEquals(ae.tsStart, tsPool.head, "ts start")
      assertEquals(ae.tsEnd, tsPool(3), "ts end")

      val ae2 = result.tail.head

      assertEquals(ae2.deviceId, "d3")
      assertEquals(ae2.seqStart, 9L, "seq start")
      assertEquals(ae2.seqEnd, 13L, "seq end")
      assertEquals(ae2.tsStart, tsPool(7), "ts start")
      assertEquals(ae2.tsEnd, tsPool.last, "ts end")

  override def startContainers(): Containers =
    PostgreSQLContainer
      .Def(DockerImageName.parse("postgis/postgis:18-3.7-alpine").asCompatibleSubstituteFor("postgres"))
      .start()

  override def afterContainersStart(containers: Containers): Unit =
    super.afterContainersStart(containers)
    containers match
      case pg =>
        sys.props("postgresql.username") = pg.container.getUsername
        sys.props("postgresql.password") = pg.container.getPassword
        sys.props("postgresql.url") = pg.container.getJdbcUrl
        ConfigFactory.invalidateCaches()

        PgFixture(pg).createSchema()

  override def beforeEach(context: BeforeEach): Unit =
    withContainers: pg =>
      PgFixture(pg).executeSql(
        """TRUNCATE
          |silver.measurements, silver.devices,
          |gold.anomaly_episodes""".stripMargin,
      )

  private def ts(i: Instant) = i.truncatedTo(ChronoUnit.MILLIS)
