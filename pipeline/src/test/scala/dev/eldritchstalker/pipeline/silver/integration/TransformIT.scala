package dev.eldritchstalker.pipeline.silver.integration

import com.dimafeng.testcontainers.MongoDBContainer
import com.dimafeng.testcontainers.PostgreSQLContainer
import com.dimafeng.testcontainers.lifecycle.and
import com.dimafeng.testcontainers.munit.TestContainersForEach
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.domain.AuditDb
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.DlqDb
import dev.eldritchstalker.pipeline.domain.DlqDb.Name
import dev.eldritchstalker.pipeline.domain.DomainRejectionReason
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason
import dev.eldritchstalker.pipeline.silver.Transform
import dev.eldritchstalker.pipeline.silver.integration.kit.Pg
import dev.eldritchstalker.pipeline.silver.integration.kit.PgFixture
import munit.FunSuite
import org.mongodb.scala.*
import org.mongodb.scala.Document
import org.mongodb.scala.MongoClient
import org.mongodb.scala.SingleObservableFuture
import org.mongodb.scala.bson.BsonInt64
import org.mongodb.scala.model.Projections
import org.testcontainers.utility.DockerImageName

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import scala.concurrent.Await
import scala.concurrent.duration.DurationInt
import scala.util.Using

class TransformIT extends FunSuite with TestContainersForEach:

  override type Containers = MongoDBContainer and PostgreSQLContainer
  private val BatchId: Long = -1L

  test("3 valid messages in bronze -> 3 valid messages in measurements, empty DLQ, audit numbers match, success"):
    withContainers:
      case mongo and pg =>
        val mongoClient = MongoClient(mongo.replicaSetUrl)

        if !setupBronze(
            mongoClient,
            Seq(
              raw(
                "sensors/temp",
                """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": 1794764504, "measurement": 1}""",
              ),
              raw(
                "sensors/emf",
                """{"schema_version": 1, "device_id": "device-e01d3", "seq": 1, "ts": 1794764504, "measurement": 10}""",
              ),
              raw(
                "sensors/sound",
                """{"schema_version": 1, "device_id": "device-s01a6", "seq": 1, "ts": 1794764504, "measurement": 30}""",
              ),
            ),
          ).wasAcknowledged()
        then fail("Could not set up bronze")

        Transform.run(BatchId) match
          case Left(t)       => fail(s"Expected success, got ${t.msg} instead")
          case Right(result) =>
            assertEquals(result.countRaw, 3L)
            assertEquals(result.countInvalidDomain, 0L)
            assertEquals(result.countInvalidStructure, 0L)

            checkPg(pg, 0L, 3L)
            checkAudit(mongoClient, 3L, 0L, 0L)
            checkDlq(mongoClient, Seq.empty[String])

  test(
    "3 valid + 3 invalid (1 with unknown device, 1 with measurement out of range, 1 with unparseable ts) + 1 duplicate messages in bronze -> 3 valid messages in measurements, 3 records in DLQ, audit numbers match, success",
  ):
    withContainers:
      case mongo and pg =>
        val mongoClient = MongoClient(mongo.replicaSetUrl)

        if !setupBronze(
            mongoClient,
            Seq(
              raw(
                "sensors/temp",
                """{"schema_version": 1, "device_id": "device-t01a3", "seq": 1, "ts": 1794764504, "measurement": 1}""",
              ),
              raw(
                "sensors/emf",
                """{"schema_version": 1, "device_id": "device-e01d3", "seq": 1, "ts": 1794764504, "measurement": 10}""",
              ),
              raw(
                "sensors/sound",
                """{"schema_version": 1, "device_id": "device-s01a6", "seq": 1, "ts": 1794764504, "measurement": 30}""",
              ),
              raw(
                "sensors/sound",
                """{"schema_version": 1, "device_id": "device-s01a6", "seq": 1, "ts": 1794764504, "measurement": 35}""",
              ),
              raw(
                "sensors/temp",
                """{"schema_version": 1, "device_id": "potato", "seq": 1, "ts": 1794764504, "measurement": 1}""",
              ),
              raw(
                "sensors/emf",
                """{"device_id": "device-e01d3", "seq": 1, "ts": 1794764504, "measurement": 10}""",
              ),
              raw(
                "sensors/sound",
                """{"schema_version": 1, "device_id": "device-s02b2", "seq": 1, "ts": "potato", "measurement": 30}""",
              ),
            ),
          ).wasAcknowledged()
        then fail("Could not set up bronze")

        Transform.run(BatchId) match
          case Left(t)       => fail(s"Expected success, got ${t.msg} instead")
          case Right(result) =>
            assertEquals(result.countRaw, 7L)
            assertEquals(result.countInvalidDomain, 2L)
            assertEquals(result.countInvalidStructure, 1L)

            checkPg(pg, 0L, 3L)
            checkAudit(mongoClient, 7L, 1L, 2L)
            checkDlq(
              mongoClient,
              Seq(
                DomainRejectionReason.UnknownDeviceId.label,
                StructuralRejectionReason.MissingSchemaVersion.label,
                DomainRejectionReason.UnparseableTimestamp.label,
              ),
            )

  override def startContainers(): Containers =
    System.setProperty("MQTT_PIPELINE_USR", "")
    System.setProperty("MQTT_PIPELINE_PSWD", "")
    System.setProperty("PIPELINE_PASSWORD", "")

    val mongo = MongoDBContainer.Def(DockerImageName.parse("mongo:9.0-resolute")).start()
    val pg = PostgreSQLContainer
      .Def(DockerImageName.parse("postgis/postgis:18-3.7-alpine").asCompatibleSubstituteFor("postgres"))
      .start()

    mongo and pg

  override def afterContainersStart(containers: Containers): Unit =
    super.afterContainersStart(containers)
    containers match
      case mongo and pg =>
        sys.props("mongo.connection-str") = s"mongodb://${mongo.host}:${mongo.mappedPort(27017)}/?directConnection=true"
        sys.props("transformation.devices-config-path") = "/tmp/devices.json"
        sys.props("postgresql.username") = pg.container.getUsername
        sys.props("postgresql.password") = pg.container.getPassword
        sys.props("postgresql.url") = pg.container.getJdbcUrl
        sys.props("spark.master") = "local[*]"
        ConfigFactory.invalidateCaches()

        Using.resource(PgFixture(pg).conn): connection =>
          Using.resource(connection.createStatement()): stmt =>
            stmt.execute(Pg.CreateInstructions)

  override def beforeAll(): Unit =
    Files.writeString(
      Path.of("/tmp/devices.json"),
      """{"devices": {
        |"Temperature": [{"device_id": "device-t01a3", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"},
        |{"device_id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"},
        |{"device_id": "device-t03c9", "longitude": -73.9654, "latitude": 40.7829, "tz": "America/New_York"}],
        |"GeigerCounter": [{"device_id": "device-g01m4", "longitude": -73.9822, "latitude": 40.7535, "tz": "America/New_York"}],
        |"ElectromagneticField": [{"device_id": "device-e01d3", "longitude": -73.9830, "latitude": 40.7528, "tz": "America/New_York"}],
        |"Sound": [{"device_id": "device-s01a6", "longitude": -73.9815, "latitude": 40.7538, "tz": "America/New_York"},
        |{"device_id": "device-s02b2", "longitude": -73.9848, "latitude": 40.7578, "tz": "America/New_York"}],
        |"Ion": [{"device_id": "device-i01f3", "longitude": -73.9828, "latitude": 40.7530, "tz": "America/New_York"}]
        |}}""".stripMargin,
    )

  private def raw(topic: String, payload: String) = Document(
    "batch_id" -> BsonInt64(BatchId),
    "topic" -> topic,
    "received_at" -> Instant.now().toEpochMilli,
    "payload" -> payload,
  )

  private def setupBronze(mongoClient: MongoClient, msgs: Seq[Document]) =
    Await.result(
      mongoClient
        .getDatabase(BronzeDb.Name)
        .getCollection(BronzeDb.RawCollectionName)
        .insertMany(msgs)
        .toFuture(),
      5.seconds,
    )

  private def checkAudit(
      mongoClient: MongoClient,
      expectedRaw: Long,
      expectedInvalidStruct: Long,
      expectedInvalidDomain: Long,
  ): Unit =
    val doc = Await.result(
      mongoClient
        .getDatabase(AuditDb.Name)
        .getCollection(AuditDb.TransformationCollectionName)
        .find()
        .first()
        .toFuture(),
      5.seconds,
    )
    doc.get("count_raw").map(_.asInt64().getValue) match
      case Some(num) => assertEquals(num, expectedRaw)
      case None      => fail("Expected count_raw field in audit")
    doc.get("count_invalid_struct").map(_.asInt64().getValue) match
      case Some(num) => assertEquals(num, expectedInvalidStruct)
      case None      => fail("Expected count_invalid_struct field in audit")
    doc.get("count_invalid_domain").map(_.asInt64().getValue) match
      case Some(num) => assertEquals(num, expectedInvalidDomain)
      case None      => fail("Expected count_invalid_domain field in audit")

  private def checkDlq(mongoClient: MongoClient, expectedRejectionReasons: Seq[String]): Unit =
    assertEquals(
      Await
        .result(
          mongoClient
            .getDatabase(Name)
            .getCollection(DlqDb.RejectedCollectionName)
            .find()
            .projection(Projections.fields(Projections.include("rejection_reason"), Projections.excludeId()))
            .toFuture(),
          5.seconds,
        )
        .map(_("rejection_reason").asString().getValue)
        .sorted,
      expectedRejectionReasons.sorted,
      "rejection reasons",
    )

  private def checkPg(pg: PostgreSQLContainer, expectedInStaging: Long, expectedInFinal: Long): Unit =
    val pgDb = PgFixture(pg)

    assertEquals(pgDb.countSilverStagingRows, expectedInStaging)
    assertEquals(pgDb.countSilverRows, expectedInFinal)
