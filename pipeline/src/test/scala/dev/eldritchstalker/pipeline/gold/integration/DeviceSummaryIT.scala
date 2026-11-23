package dev.eldritchstalker.pipeline.gold.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.gold.integration.kit.DeviceMonthlySummary
import dev.eldritchstalker.pipeline.gold.integration.kit.Measurement
import dev.eldritchstalker.pipeline.gold.integration.kit.PgFixture
import dev.eldritchstalker.pipeline.gold.integration.kit.TsLdGen
import munit.FunSuite
import org.testcontainers.utility.DockerImageName

import java.time.Instant
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ArrayBuffer

class DeviceSummaryIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer
  private val dateFormatter = DateTimeFormatter.ofPattern("yyyy-MM")

  test("have 4 measurements 1 month apart up to and including the current month -> 4 rows"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val now = LocalDate.now

      db.insertMeasurements(
        (0 to 3).map: i =>
          measurement("d1", i + 1, i, now),
      )

      val result = db.findDeviceMonthlySummary
      assertEquals(result.size, 4)

      val expectedRows = (0 to 3).map: i =>
        ExpectedMonth("d1", dateFormatter.format(now.minusMonths(i)), 1, 0, 0.0, if i == 3 then 0 else 1, 0, 0.0)

      (0 to 3).foreach: i =>
        assertEverything(i, result, expectedRows)

  test("have 2 suspicious measurements and a normal one one month ago and 1 suspicious in the current month -> 2 rows"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val now = LocalDate.now

      db.insertMeasurements(
        (0 to 2).map: i =>
          measurement("d1", i + 1, 1, now, true)
        ++ Seq(measurement("d1", 4, 1, now), measurement("d1", 5, 0, now, true)),
      )

      val result = db.findDeviceMonthlySummary
      assertEquals(result.size, 2)

      val expectedRows = Seq(
        ExpectedMonth(
          "d1",
          dateFormatter.format(now),
          total = 1,
          sus = 1,
          pctSus = 100.00,
          prevTotal = 4,
          prevSus = 3,
          prevPctSus = 75.00,
        ),
        ExpectedMonth(
          "d1",
          dateFormatter.format(now.minusMonths(1)),
          total = 4,
          sus = 3,
          pctSus = 75.00,
          prevTotal = 0,
          prevSus = 0,
          prevPctSus = 0.0,
        ),
      )

      (0 to 1).foreach: i =>
        assertEverything(i, result, expectedRows)

  test("have 2 measurements: 1 for this month, 1 for 2 months ago -> 3 rows"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val now = LocalDate.now

      db.insertMeasurements(
        Seq(
          measurement("d1", 1, 0, now),
          measurement("d1", 2, 2, now),
        ),
      )

      val result = db.findDeviceMonthlySummary
      assertEquals(result.size, 3)

      val expectedRows = (0 to 2).map: i =>
        ExpectedMonth(
          "d1",
          dateFormatter.format(now.minusMonths(i)),
          total = if i == 1 then 0 else 1,
          sus = 0,
          pctSus = 0.0,
          prevTotal = if i == 0 || i == 2 then 0 else 1,
          prevSus = 0,
          prevPctSus = 0.0,
        )

      (0 to 2).foreach: i =>
        assertEverything(i, result, expectedRows)

  test("have 2 measurements: 1 for this month, 1 for 2 months ago, suspicious and normal -> 3 rows"):
    withContainers: pg =>
      val db = PgFixture(pg)
      val now = LocalDate.now

      db.insertMeasurements(
        Seq(
          measurement("d1", 1, 0, now, true),
          measurement("d1", 2, 2, now),
        ),
      )

      val result = db.findDeviceMonthlySummary
      assertEquals(result.size, 3)

      val expectedRows = (0 to 2).map: i =>
        ExpectedMonth(
          "d1",
          dateFormatter.format(now.minusMonths(i)),
          total = if i == 1 then 0 else 1,
          sus = if i == 0 then 1 else 0,
          pctSus = if i == 0 then 100.0 else 0,
          prevTotal = if i == 0 || i == 2 then 0 else 1,
          prevSus = 0,
          prevPctSus = 0.0,
        )

      (0 to 2).foreach: i =>
        assertEverything(i, result, expectedRows)

  test(
    "have 2 measurements: 1 for this month, 1 for 2 months ago for 1 device, and 3 measurements for consecutive months for another device -> 6 rows",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)
      val now = LocalDate.now

      db.insertMeasurements(
        Seq(
          measurement("d1", 1, 0, now),
          measurement("d1", 2, 2, now),
        )
        ++
          (0 to 2).map: i =>
            measurement("d2", 1 + i, i, now),
      )

      val result = db.findDeviceMonthlySummary
      assertEquals(result.size, 6)

      val expectedRows = ((0 to 2).map: i =>
        ExpectedMonth(
          "d1",
          dateFormatter.format(now.minusMonths(i)),
          total = if i == 1 then 0 else 1,
          sus = 0,
          pctSus = 0.0,
          prevTotal = if i == 0 || i == 2 then 0 else 1,
          prevSus = 0,
          prevPctSus = 0.0,
        ))
      ++
        (0 to 2).map: i =>
          ExpectedMonth(
            "d2",
            dateFormatter.format(now.minusMonths(i)),
            total = 1,
            sus = 0,
            pctSus = 0.0,
            prevTotal = if i == 2 then 0 else 1,
            prevSus = 0,
            prevPctSus = 0.0,
          )

      (0 to 5).foreach: i =>
        assertEverything(i, result, expectedRows)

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
          |silver.measurements""".stripMargin,
      )

  private def measurement(deviceId: String, seq: Long, monthsAgo: Int, now: LocalDate, isSus: Boolean = false) =
    Measurement(deviceId, 1L, seq, isSus, Instant.now, TsLdGen(now).minusMonths(monthsAgo))

  private case class ExpectedMonth(
      deviceId: String,
      month: String,
      total: Int,
      sus: Int,
      pctSus: Double,
      prevTotal: Int,
      prevSus: Int,
      prevPctSus: Double,
  )

  private def assertEverything(
      i: Int,
      result: ArrayBuffer[DeviceMonthlySummary],
      expectedRows: Seq[ExpectedMonth],
  ): Unit =
    assertEquals(result(i).month, expectedRows(i).month, "month")
    assertEquals(result(i).deviceId, expectedRows(i).deviceId, "device id")
    assertEquals(result(i).total, expectedRows(i).total, "total")
    assertEquals(result(i).sus, expectedRows(i).sus, "sus")
    assertEquals(result(i).pctSus, expectedRows(i).pctSus, "pct sus")
    assertEquals(result(i).prevSus, expectedRows(i).prevSus, "prev sus")
    assertEquals(result(i).prevTotal, expectedRows(i).prevTotal, "prev total")
    assertEquals(result(i).prevPctSus, expectedRows(i).prevPctSus, "prev pct sus")
