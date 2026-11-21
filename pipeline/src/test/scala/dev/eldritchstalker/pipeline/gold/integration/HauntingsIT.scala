package dev.eldritchstalker.pipeline.gold.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.gold.integration.kit.{ PgFixture, StagingRecord }
import dev.eldritchstalker.pipeline.silver.StagingHandler
import munit.FunSuite
import org.testcontainers.utility.DockerImageName

import java.time.{ Instant, LocalDate, ZoneOffset }
import java.time.temporal.ChronoUnit
import java.time.temporal.ChronoUnit.{ HOURS, MINUTES }

class HauntingsIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer
  private val tsPool = (1 to 10).map(i => ts(Instant.now.plus(i, ChronoUnit.SECONDS))).toList

  test("have 2 devices of different types in a 1 km radius each with 3 suspicious measurements -> 1 haunting"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d2", "tomato", batchId, 5L, true, tsPool(1), ts(Instant.now), 40.7528, -73.9830),
          StagingRecord("d2", "tomato", batchId, 7L, true, tsPool(2), ts(Instant.now), 40.7528, -73.9830),
          StagingRecord("d2", "tomato", batchId, 9L, true, tsPool(4), ts(Instant.now), 40.7528, -73.9830),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 1, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, tsPool.head)
      assertEquals(haunting.endTs, tsPool(4))

  test(
    "have 2 devices of different types in a 1 km radius each with 3 suspicious measurements + distant start_ts + overlapping anomaly interval -> 1 haunting",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1
      val epTsEnd = tsPool(4).plus(1, HOURS)

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord(
            "d1",
            "potato",
            batchId,
            3L,
            true,
            tsPool(2).plus(1, HOURS),
            ts(Instant.now),
            40.7490,
            -73.9860,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            5L,
            true,
            tsPool.head.plus(30, MINUTES),
            ts(Instant.now),
            40.7528,
            -73.9830,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            7L,
            true,
            tsPool(2).plus(30, MINUTES),
            ts(Instant.now),
            40.7528,
            -73.9830,
          ),
          StagingRecord("d2", "tomato", batchId, 9L, true, epTsEnd, ts(Instant.now), 40.7528, -73.9830),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 1, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, tsPool.head)
      assertEquals(haunting.endTs, epTsEnd)

  test("have 3 devices of different types in a 1 km radius each with 3 suspicious measurements -> 1 haunting"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d2", "tomato", batchId, 5L, true, tsPool(3), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 7L, true, tsPool(4), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 9L, true, tsPool(5), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d3", "radish", batchId, 5L, true, tsPool(6), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "radish", batchId, 7L, true, tsPool(7), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "radish", batchId, 9L, true, tsPool(8), ts(Instant.now), 40.7595, -73.9878),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 3, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 1, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2,d3")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, tsPool.head)
      assertEquals(haunting.endTs, tsPool(8))

  test(
    "have 3 devices of different types 1 km radius, one with 3 sus, 1 normal, 3 sus measurements, the other 2 with 3 suspicious measurements -> 2 hauntings",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1
      val ld = LocalDate.of(2026, 11, 21)

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, ts(ld, 10, 0), ts(Instant.now), 40.7490, -73.9950),
          StagingRecord("d1", "potato", batchId, 2L, true, ts(ld, 10, 1), ts(Instant.now), 40.7490, -73.9950),
          StagingRecord("d1", "potato", batchId, 3L, true, ts(ld, 10, 3), ts(Instant.now), 40.7490, -73.9950),
          StagingRecord("d1", "potato", batchId, 4L, false, ts(ld, 10, 4), ts(Instant.now), 40.7490, -73.9950),

          StagingRecord("d1", "potato", batchId, 5L, true, ts(ld, 11, 0), ts(Instant.now), 40.7490, -73.9950),
          StagingRecord("d1", "potato", batchId, 6L, true, ts(ld, 11, 1), ts(Instant.now), 40.7490, -73.9950),
          StagingRecord("d1", "potato", batchId, 7L, true, ts(ld, 11, 3), ts(Instant.now), 40.7490, -73.9950),

          StagingRecord("d2", "tomato", batchId, 5L, true, ts(ld, 10, 2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d2", "tomato", batchId, 7L, true, ts(ld, 10, 3), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d2", "tomato", batchId, 9L, true, ts(ld, 10,5), ts(Instant.now), 40.7490, -73.9860),

          StagingRecord("d3", "radish", batchId, 5L, true, ts(ld, 11, 1), ts(Instant.now), 40.7490, -73.9770),
          StagingRecord("d3", "radish", batchId, 7L, true, ts(ld, 11,2), ts(Instant.now), 40.7490, -73.9770),
          StagingRecord("d3", "radish", batchId, 9L, true, ts(ld, 11, 4), ts(Instant.now), 40.7490, -73.9770),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 4, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 2, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, ts(ld, 10, 0))
      assertEquals(haunting.endTs, ts(ld, 10,5))

      val haunting2 = result(1)
      assertEquals(haunting2.devices, "d1,d3")
      assertEquals(haunting2.clusterId, "d1")
      assertEquals(haunting2.startTs, ts(ld, 11, 0))
      assertEquals(haunting2.endTs, ts(ld, 11, 4))

  test("have 3 devices (only 2 of different types) in a 1 km radius each with 3 suspicious measurements -> 1 haunting"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d2", "tomato", batchId, 5L, true, tsPool(3), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 7L, true, tsPool(4), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 9L, true, tsPool(5), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d3", "potato", batchId, 5L, true, tsPool(6), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "potato", batchId, 7L, true, tsPool(7), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "potato", batchId, 9L, true, tsPool(8), ts(Instant.now), 40.7595, -73.9878),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 3, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 1, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2,d3")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, tsPool.head)
      assertEquals(haunting.endTs, tsPool(8))

  test(
    "have 3 devices of different types in a 1 km radius each with 3 suspicious measurements + transitive overlap of anomaly ep interval -> 1 haunting",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1
      val ld = LocalDate.of(2026, 11, 21)
      val (start, end) = (ts(ld, 10, 0), ts(ld, 10, 28))

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, start, ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 2L, true, ts(ld, 10, 3), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d1", "potato", batchId, 3L, true, ts(ld, 10, 10), ts(Instant.now), 40.7589, -73.9842),
          StagingRecord("d2", "tomato", batchId, 5L, true, ts(ld, 10, 9), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 7L, true, ts(ld, 10, 15), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d2", "tomato", batchId, 9L, true, ts(ld, 10, 19), ts(Instant.now), 40.7568, -73.9871),
          StagingRecord("d3", "radish", batchId, 5L, true, ts(ld, 10, 18), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "radish", batchId, 7L, true, ts(ld, 10, 25), ts(Instant.now), 40.7595, -73.9878),
          StagingRecord("d3", "radish", batchId, 9L, true, end, ts(Instant.now), 40.7595, -73.9878),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 3, "anomalies size")

      val result = db.findHauntings
      assertEquals(result.size, 1, "hauntings size")

      val haunting = result.head
      assertEquals(haunting.devices, "d1,d2,d3")
      assertEquals(haunting.clusterId, "d1")
      assertEquals(haunting.startTs, start)
      assertEquals(haunting.endTs, end)

  test(
    "have 2 devices in a 1 km radius each with 3 suspicious measurements, 1 hour between their anomaly episodes -> no hauntings",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            5L,
            true,
            tsPool(1).plus(1, HOURS),
            ts(Instant.now),
            40.7528,
            -73.9830,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            7L,
            true,
            tsPool(2).plus(1, HOURS),
            ts(Instant.now),
            40.7528,
            -73.9830,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            9L,
            true,
            tsPool(4).plus(1, HOURS),
            ts(Instant.now),
            40.7528,
            -73.9830,
          ),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")
      assert(db.findHauntings.isEmpty, "hauntings size")

  test("have 2 devices not in a 1 km radius each with 3 suspicious measurements -> no hauntings"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d2", "tomato", batchId, 5L, true, tsPool(1), ts(Instant.now), 40.7600, -73.9200),
          StagingRecord("d2", "tomato", batchId, 7L, true, tsPool(2), ts(Instant.now), 40.7600, -73.9200),
          StagingRecord("d2", "tomato", batchId, 9L, true, tsPool(4), ts(Instant.now), 40.7600, -73.9200),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")
      assert(db.findHauntings.isEmpty, "hauntings size")

  test(
    "have 2 devices not in a 1 km radius each with 3 suspicious measurements + exactly 7 minutes between anomalies -> no hauntings",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            5L,
            true,
            tsPool.head.plus(7, MINUTES),
            ts(Instant.now),
            40.7600,
            -73.9200,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            7L,
            true,
            tsPool(2).plus(7, MINUTES),
            ts(Instant.now),
            40.7600,
            -73.9200,
          ),
          StagingRecord(
            "d2",
            "tomato",
            batchId,
            9L,
            true,
            tsPool(4).plus(7, MINUTES),
            ts(Instant.now),
            40.7600,
            -73.9200,
          ),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")
      assert(db.findHauntings.isEmpty, "hauntings size")

  test("have 2 devices of the same type in a 1 km radius each with 3 suspicious measurements -> no hauntings"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val batchId = 1

      db.insertStagings(
        Seq(
          StagingRecord("d1", "potato", batchId, 1L, true, tsPool.head, ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 2L, true, tsPool(1), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d1", "potato", batchId, 3L, true, tsPool(2), ts(Instant.now), 40.7490, -73.9860),
          StagingRecord("d2", "potato", batchId, 5L, true, tsPool(1), ts(Instant.now), 40.7528, -73.9830),
          StagingRecord("d2", "potato", batchId, 7L, true, tsPool(2), ts(Instant.now), 40.7528, -73.9830),
          StagingRecord("d2", "potato", batchId, 9L, true, tsPool(4), ts(Instant.now), 40.7528, -73.9830),
        ),
      )

      StagingHandler.merge(db.cfg)
      db.executeSql(s"SELECT gold.refresh_anomaly_episodes($batchId)")

      assertEquals(db.findAnomalyEpisodes.size, 2, "anomalies size")
      assert(db.findHauntings.isEmpty, "hauntings size")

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
          |silver.measurements, silver.devices, silver.staging_measurements,
          |gold.anomaly_episodes""".stripMargin,
      )

  private def ts(i: Instant) = i.truncatedTo(ChronoUnit.MILLIS)

  private def ts(ld: LocalDate, hour: Int, minutes: Int) = ld.atTime(hour, minutes).atZone(ZoneOffset.UTC).toInstant
