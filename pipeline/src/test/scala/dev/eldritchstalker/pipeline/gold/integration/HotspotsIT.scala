package dev.eldritchstalker.pipeline.gold.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.gold.integration.kit.AnomalyEpisode
import dev.eldritchstalker.pipeline.gold.integration.kit.Device
import dev.eldritchstalker.pipeline.gold.integration.kit.PgFixture
import dev.eldritchstalker.pipeline.gold.integration.kit.TsGen.ts
import dev.eldritchstalker.pipeline.gold.integration.kit.TsLdGen
import munit.FunSuite
import org.testcontainers.utility.DockerImageName

import java.time.Instant
import java.time.LocalDate
import java.time.temporal.ChronoUnit

class HotspotsIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer
  private val ld: LocalDate = LocalDate.of(2026, 11, 1)

  test("have 20 anomalies that create 10 hauntings spread over 10 consecutive days -> 1 hotspot"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      db.insertAnomalies(anomaliesForDay(ld, 10))

      assertEquals(db.findAnomalyEpisodes.size, 20)
      assertEquals(db.findHauntings.size, 10)

      val hotspots = db.findHotspots
      assertEquals(hotspots.size, 1)
      val h = hotspots.head
      assertEquals(h.clusterId, "d1")
      assertEquals(h.devices, "d1,d2")
      assertEquals(h.count, 10)
      assertEquals(h.lastDay, ts(11, 10)(0, 0))

  test("have 62 anomalies that create 31 hauntings spread over 31 consecutive days -> 1 hotspot"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      db.insertAnomalies(anomaliesForDay(ld, 31))

      assertEquals(db.findAnomalyEpisodes.size, 62)
      assertEquals(db.findHauntings.size, 31)

      val hotspots = db.findHotspots
      assertEquals(hotspots.size, 1)

      val h = hotspots.head
      assertEquals(h.clusterId, "d1")
      assertEquals(h.devices, "d1,d2")
      assertEquals(h.count, 30)
      assertEquals(h.lastDay, ts(12, 1)(0, 0))

  test("have 10 anomalies in 5 consecutive days and 10 more in 5 consecutive days after a gap of 15 days -> 1 hotspot"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      db.insertAnomalies(
        anomaliesForDay(ld, 5) ++ anomaliesForDay(LocalDate.of(2026, 11, 20), 5),
      )

      assertEquals(db.findAnomalyEpisodes.size, 20)
      assertEquals(db.findHauntings.size, 10)

      val hotspots = db.findHotspots
      assertEquals(hotspots.size, 1)
      assertEquals(hotspots.head.count, 10)

  test("have 10 haunting episodes in one day -> 1 hotspot"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      val lsGen = TsLdGen(ld)
      db.insertAnomalies(
        (1 to 10).flatMap: seq =>
          Seq(
            AnomalyEpisode("d1", seq, seq + 2, lsGen.ts(seq, 1), lsGen.ts(seq, 23)),
            AnomalyEpisode("d2", seq, seq + 3, lsGen.ts(seq, 2), lsGen.ts(seq, 25)),
          ),
      )

      assertEquals(db.findAnomalyEpisodes.size, 20)
      assertEquals(db.findHauntings.size, 10)
      assertEquals(db.findHotspots.size, 1)

  test("have 10 haunting episodes in one day and one more after 30 days -> 1 hotspot, last haunting is ignored"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      val lsGen = TsLdGen(ld)
      db.insertAnomalies(
        anomaliesForDay(ld.plus(30, ChronoUnit.DAYS), 1)
        ++
          (1 to 10).flatMap: seq =>
            Seq(
              AnomalyEpisode("d1", seq, seq + 2, lsGen.ts(seq, 1), lsGen.ts(seq, 23)),
              AnomalyEpisode("d2", seq, seq + 3, lsGen.ts(seq, 2), lsGen.ts(seq, 25)),
            ),
      )

      assertEquals(db.findAnomalyEpisodes.size, 22)
      assertEquals(db.findHauntings.size, 11)

      val hotspots = db.findHotspots
      assertEquals(hotspots.size, 1)
      assertEquals(hotspots.head.count, 10)
      assertEquals(hotspots.head.lastDay, lsGen.ts(0, 0))

  test("have 10 haunting episodes in one month of one cluster, and 9 for another -> 1 hotspot"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
          Device("d3", "carrot", 40.7850, -73.9680),
          Device("d4", "onion", 40.7880, -73.9650),
        ),
      )

      val lsGen = TsLdGen(ld)
      db.insertAnomalies(
        anomaliesForDay(ld, 10)
        ++
          (1 to 9).flatMap: seq =>
            Seq(
              AnomalyEpisode("d3", seq, seq + 2, lsGen.ts(seq, 1), lsGen.ts(seq, 23)),
              AnomalyEpisode("d4", seq, seq + 3, lsGen.ts(seq, 2), lsGen.ts(seq, 25)),
            ),
      )

      assertEquals(db.findAnomalyEpisodes.size, 38)
      assertEquals(db.findHauntings.size, 19)

      val hotspots = db.findHotspots
      assertEquals(hotspots.size, 1)
      assertEquals(hotspots.head.clusterId, "d1")
      assertEquals(hotspots.head.devices, "d1,d2")
      assertEquals(hotspots.head.count, 10)

  test(
    "have 10 anomalies in 5 consecutive days and 10 more in 5 consecutive days after a gap of 25 days -> no hotspots",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      db.insertAnomalies(
        anomaliesForDay(ld, 5) ++ anomaliesForDay(LocalDate.of(2026, 11, 30), 5),
      )

      assertEquals(db.findAnomalyEpisodes.size, 20)
      assertEquals(db.findHauntings.size, 10)

      assert(db.findHotspots.isEmpty)

  test("have 18 anomalies that create 9 hauntings spread over 9 consecutive days -> no hotspots"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertDevices(
        Seq(
          Device("d1", "potato", 40.7490, -73.9860),
          Device("d2", "tomato", 40.7528, -73.9830),
        ),
      )

      db.insertAnomalies(anomaliesForDay(ld, 9))

      assertEquals(db.findAnomalyEpisodes.size, 18)
      assertEquals(db.findHauntings.size, 9)

      assert(db.findHotspots.isEmpty)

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

  private def anomaliesForDay(seed: LocalDate, days: Int) =
    val lsGen = TsLdGen(seed)

    (0 until days).flatMap: day =>
      val seq = seed.toEpochDay + day

      Seq(
        AnomalyEpisode("d1", seq, seq + 2, lsGen.ts(day)(1, 1), lsGen.ts(day)(2, 3)),
        AnomalyEpisode("d2", seq, seq + 3, lsGen.ts(day)(1, 2), lsGen.ts(day)(2, 5)),
      )
