package dev.eldritchstalker.pipeline.gold.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.gold.integration.kit.Device
import dev.eldritchstalker.pipeline.gold.integration.kit.Measurement
import dev.eldritchstalker.pipeline.gold.integration.kit.PgFixture
import dev.eldritchstalker.pipeline.gold.integration.kit.TsLdGen
import munit.FunSuite
import org.testcontainers.utility.DockerImageName

import java.time.Instant
import java.time.LocalDate
import java.time.temporal.ChronoUnit

class DataFreshnessIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer
  private val ld: LocalDate = LocalDate.of(2026, 11, 1)

  test("have 3 devices, 1 with without any measurements -> 2 devices appear with STALE status, one with NEVER_SEEN"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val gen = TsLdGen(ld)

      db.insertDevices(
        Seq(Device("d1", "tomato", 1L, 1L), Device("d2", "tomato", 1L, 1L), Device("d3", "potato", 1L, 1L)),
      )
      db.insertMeasurements(
        (0 until 5).map: i =>
          Measurement("d1", 1L, i, true, gen.ts(1 + i, 1), gen.ts(1 + i, 1))
        ++
          (0 until 7).map: i =>
            Measurement("d2", 1L, i, true, gen.ts(1 + i, 1), gen.ts(1 + i, 1)),
      )

      val result = db.findDataFreshness
      assertEquals(result.size, 3)

      val d1 = result.head
      assertEquals(d1.deviceId, "d1")
      assertEquals(d1.status, "STALE")
      assertEquals(d1.deviceType, "tomato")
      assertEquals(d1.countMeasurements, 5)

      val d2 = result(1)
      assertEquals(d2.deviceId, "d2")
      assertEquals(d2.status, "STALE")
      assertEquals(d2.deviceType, "tomato")
      assertEquals(d2.countMeasurements, 7)

      val d3 = result(2)
      assertEquals(d3.deviceId, "d3")
      assertEquals(d3.status, "NEVER_SEEN")
      assertEquals(d3.deviceType, "potato")
      assertEquals(d3.countMeasurements, 0)

  test("have 1 device with 5 old measurements and 7 just added -> status ACTIVE, 12 counted measurements"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val gen = TsLdGen(ld)

      db.insertDevices(
        Seq(Device("d1", "tomato", 1L, 1L)),
      )
      db.insertMeasurements(
        (0 until 5).map: i =>
          Measurement("d1", 1L, i, true, gen.ts(1 + i, 1), gen.ts(1 + i, 1))
        ++
          (0 until 7).map: i =>
            Measurement("d1", 2L, 5 + i, true, gen.ts(1 + i, 1), Instant.now),
      )

      val result = db.findDataFreshness
      assertEquals(result.size, 1)

      val d1 = result.head
      assertEquals(d1.deviceId, "d1")
      assertEquals(d1.status, "ACTIVE")
      assertEquals(d1.deviceType, "tomato")
      assertEquals(d1.countMeasurements, 12)

  test("have 1 device with 1 measurement 15 minutes ago -> status STALE, 1 counted measurement"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val gen = TsLdGen(ld)

      db.insertDevices(
        Seq(Device("d1", "tomato", 1L, 1L)),
      )
      db.insertMeasurements(Seq(Measurement("d1", 1L, 1, true, Instant.now, Instant.now.minus(15, ChronoUnit.MINUTES))))

      val result = db.findDataFreshness
      assertEquals(result.size, 1)

      val d1 = result.head
      assertEquals(d1.deviceId, "d1")
      assertEquals(d1.status, "STALE")
      assertEquals(d1.deviceType, "tomato")
      assertEquals(d1.countMeasurements, 1)

  test("have 1 device without measurements, add one -> status changes from NEVER_SEEN to ACTIVE"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val gen = TsLdGen(ld)

      db.insertDevices(
        Seq(Device("d1", "tomato", 1L, 1L)),
      )

      val result1 = db.findDataFreshness
      assertEquals(result1.size, 1)
      assertEquals(result1.head.deviceId, "d1")
      assertEquals(result1.head.status, "NEVER_SEEN")

      db.insertMeasurements(Seq(Measurement("d1", 1L, 1, true, Instant.now, Instant.now)))

      val result = db.findDataFreshness
      assertEquals(result.size, 1)

      val d1 = result.head
      assertEquals(d1.deviceId, "d1")
      assertEquals(d1.status, "ACTIVE")
      assertEquals(d1.countMeasurements, 1)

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
          |silver.measurements, silver.devices""".stripMargin,
      )
