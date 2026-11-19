package dev.eldritchstalker.pipeline.silver.integration

import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.munit.TestContainersForAll
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.domain.SilverDb.MeasurementsTbl
import dev.eldritchstalker.pipeline.silver.StagingHandler
import dev.eldritchstalker.pipeline.silver.integration.kit.Pg
import dev.eldritchstalker.pipeline.silver.integration.kit.PgFixture
import munit.FunSuite
import org.postgresql.util.PSQLException
import org.testcontainers.utility.DockerImageName

import scala.util.Using

class StagingHandlerIT extends FunSuite with TestContainersForAll:
  override type Containers = PostgreSQLContainer

  test("merge one staging row -> one row inserted in measurements, staging is truncated"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertStaging("device-1", 1, 23.5)
      StagingHandler.merge(db.cfg)

      assertEquals(db.countSilverRows, 1L)
      assertEquals(db.countSilverDevicesRows, 1L)
      assertEquals(db.countSilverStagingRows, 0L)

  test(
    "merge two staging rows with the same (device_id, seq) -> one row inserted in measurements, staging is truncated",
  ):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertStaging("device-1", 1, 23.5)
      db.insertStaging("device-1", 1, 99)
      StagingHandler.merge(db.cfg)

      assertEquals(db.countSilverRows, 1L)
      assertEquals(db.countSilverDevicesRows, 1L)
      assertEquals(db.countSilverStagingRows, 0L)

  test("merge row with existing (device_id, seq) -> no overwrite"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertStaging("device-1", 1, 1)
      StagingHandler.merge(db.cfg)

      db.insertStaging("device-1", 1, 2)
      StagingHandler.merge(db.cfg)

      assertEquals(db.countSilverRows, 1L)
      assertEquals(db.countSilverDevicesRows, 1L)
      assertEquals(db.countSilverStagingRows, 0L)

  test("empty staging -> empty measurements"):
    withContainers: pg =>
      val db = PgFixture(pg)

      StagingHandler.merge(db.cfg)

      assertEquals(db.countSilverRows, 0L)
      assertEquals(db.countSilverDevicesRows, 0L)
      assertEquals(db.countSilverStagingRows, 0L)

  test("one row in staging, error on insert in measurements -> rollback, staging not touched"):
    withContainers: pg =>
      val db = PgFixture(pg)

      db.insertStaging("device-1", 1, 1)
      db.executeSql(s"ALTER TABLE $MeasurementsTbl ADD COLUMN please_fail text NOT NULL")

      intercept[PSQLException](StagingHandler.merge(db.cfg))
      db.executeSql(s"ALTER TABLE $MeasurementsTbl DROP COLUMN please_fail")

      assertEquals(db.countSilverRows, 0L)
      assertEquals(db.countSilverDevicesRows, 0L)
      assertEquals(db.countSilverStagingRows, 1L)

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

        Using.resource(PgFixture(pg).conn): connection =>
          Using.resource(connection.createStatement()): stmt =>
            stmt.execute(Pg.CreateInstructions)

  override def beforeEach(context: BeforeEach): Unit =
    withContainers: pg =>
      PgFixture(pg).executeSql("TRUNCATE silver.staging_measurements, silver.measurements, silver.devices")
