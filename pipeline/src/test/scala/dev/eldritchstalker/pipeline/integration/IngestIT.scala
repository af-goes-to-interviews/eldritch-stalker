package dev.eldritchstalker.pipeline.integration

import com.dimafeng.testcontainers.GenericContainer
import com.dimafeng.testcontainers.MongoDBContainer
import com.dimafeng.testcontainers.lifecycle.and
import com.dimafeng.testcontainers.munit.TestContainersForEach
import com.typesafe.config.ConfigFactory
import dev.eldritchstalker.pipeline.bronze.Ingest
import dev.eldritchstalker.pipeline.domain.AuditDb
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.CauseOfDemise
import dev.eldritchstalker.pipeline.domain.CauseOfDemise.CouldNotInsert
import dev.eldritchstalker.pipeline.domain.CauseOfDemise.IdleExceeded
import dev.eldritchstalker.pipeline.domain.CauseOfDemise.LostMqttConn
import dev.eldritchstalker.pipeline.domain.CauseOfDemise.TotalDurationExceeded
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.mongodb.scala.*
import org.mongodb.scala.model.Filters
import org.mongodb.scala.model.IndexOptions
import org.mongodb.scala.model.Indexes
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future
import scala.concurrent.duration.*

class IngestIT extends munit.FunSuite with TestContainersForEach:

  override type Containers = MongoDBContainer and GenericContainer

  override def startContainers(): Containers =
    val mongo = MongoDBContainer.Def(DockerImageName.parse("mongo:9.0-resolute")).start()
    val mosquitto = GenericContainer
      .Def(
        dockerImage = "eclipse-mosquitto:2",
        exposedPorts = Seq(1883),
        command = Seq("mosquitto", "-c", "/mosquitto-no-auth.conf"),
        waitStrategy = Wait.forListeningPort(),
      )
      .start()
    mongo `and` mosquitto

  override def afterContainersStart(containers: Containers): Unit =
    super.afterContainersStart(containers)
    containers match
      case mongo `and` mosquitto =>
        sys.props("mongo.connection-str") = s"mongodb://${mongo.host}:${mongo.mappedPort(27017)}/?directConnection=true"
        sys.props("mqtt.server-uri") = s"tcp://${mosquitto.host}:${mosquitto.mappedPort(1883)}"
        sys.props("mqtt.auth.ca-cert") = "/tmp"
        sys.props("ingestion.max-idle-duration") = "2"
        sys.props("ingestion.max-total-duration") = "60"
        ConfigFactory.invalidateCaches()

  test("Ingest - everything configured, 50 published messages - every message lands in bronze, run() returns Right"):
    withContainers:
      case mongo `and` mosquitto =>
        publishRetained(mosquitto, 50, i => s"""{"potato":$i}""")
        Ingest.run() match
          case Left(t)       => fail("Expected success")
          case Right(result) =>
            assertEquals(result.causeOfDemise, IdleExceeded)
            assertEquals(result.countMsgsReceived, 50L)
            assertEquals(result.countMsgsInserted, 50L)
        withRaw(mongo)(raw => assertEquals(await(raw.countDocuments().toFuture()), 50L))
        checkAudit(mongo, 50L, 50L, IdleExceeded)

  test("Ingest - payload with special characters - UTF-8 payload is stored verbatim, and metadata is correct"):
    withContainers:
      case mongo `and` mosquitto =>
        val sent = """{"ăăă":  21.50,  "unit":"°C", "ts": -1}"""
        publishRetained(mosquitto, 1, _ => sent)
        Ingest.run() match
          case Left(t)        => fail(s"Expected success, got $t")
          case Right(summary) => assertEquals(summary.countMsgsInserted, 1L)
        withRaw(mongo): raw =>
          val doc = await(raw.find().first().toFuture())
          assertEquals(doc.get("payload").map(_.asString().getValue), Some(sent))
          assert(doc.get("topic").map(_.asString().getValue).contains("sensors/1"))
          assert(
            doc.get("batch_id").map(_.asInt64().getValue).contains(-1L),
          ) // TODO update this when you get the ID from Airflow

  test("Ingest - config with mistyped mongodb connect str - failure"):
    withContainers:
      case mongo `and` mosquitto =>
        sys.props("mongo.connection-str") =
          s"mongoxdb://${mongo.host}:${mongo.mappedPort(27017)}/?directConnection=true"
        ConfigFactory.invalidateCaches()
        Ingest.run() match
          case Left(trouble) =>
            assert(trouble.msg.contains("Could not complete step: ingestion - get MongoDB client ready"))
          case Right(summary) => fail("Expected failure")

  test("Ingest - config with mistyped mqtt server uri - failure"):
    withContainers:
      case mongo `and` mosquitto =>
        sys.props("mqtt.server-uri") = s"xtcp://${mosquitto.host}:${mosquitto.mappedPort(1883)}"
        ConfigFactory.invalidateCaches()
        Ingest.run() match
          case Left(trouble) =>
            assert(trouble.msg.contains("Could not complete step: ingestion - get mqtt client ready"))
          case Right(summary) => fail("Expected failure")

  test("Ingest - config with 3s max total duration - success with cause max duration exceeded"):
    withContainers:
      case mongo `and` mosquitto =>
        sys.props("ingestion.max-idle-duration") = "5"
        sys.props("ingestion.max-total-duration") = "3"
        ConfigFactory.invalidateCaches()
        publishRetained(mosquitto, 50, i => s"""{"potato":$i}""")
        Ingest.run() match
          case Left(trouble)  => fail(s"Expected success, got $trouble")
          case Right(summary) => assertEquals(summary.causeOfDemise, TotalDurationExceeded)
        withAudit(mongo)(audit =>
          val doc = await(audit.find().first().toFuture())
          doc.get("termination").map(_.asString().getValue) match
            case Some(str) => assertEquals(str, TotalDurationExceeded.label)
            case None      => fail("Expected termination field in audit"),
        )

  test("Ingest - mongo exception on insert - success result with mismatched received/inserted counts"):
    withContainers:
      case mongo `and` mosquitto =>
        withRaw(mongo): raw =>
          await(raw.createIndex(Indexes.ascending("payload"), IndexOptions().unique(true)).toFuture())
          await(raw.insertOne(Document("payload" -> "tomato")).toFuture())
          publishRetained(mosquitto, 1, _ => "tomato")
          Ingest.run() match
            case Left(t)        => fail(s"Expected success, got $t")
            case Right(summary) =>
              assert(summary.causeOfDemise.isInstanceOf[CouldNotInsert])
              assertEquals(summary.countMsgsReceived, 1L)
              assertEquals(summary.countMsgsInserted, 0L)
          withRaw(mongo)(raw => assertEquals(await(raw.countDocuments().toFuture()), 1L))
          checkAudit(
            mongo,
            1L,
            0L,
            CouldNotInsert(
              RuntimeException(
                s"Write operation error on MongoDB server ${mongo.replicaSetUrl.replaceFirst("mongodb://([^/]+).*", "$1")}. Write error: WriteError{code=11000, message='E11000 duplicate key error collection: bronze.raw_messages index: payload_1 dup key: { payload: \"tomato\" }', details={}}.",
              ),
            ),
          )

  test("Ingest - mongo exception on insert of non-retained msg - msg redelivered, gets inserted"):
    withContainers:
      case mongo `and` mosquitto =>
        createSession(mosquitto)
        withRaw(mongo): raw =>
          await(raw.createIndex(Indexes.ascending("payload"), IndexOptions().unique(true)).toFuture())
          await(raw.insertOne(Document("payload" -> "tomato")).toFuture())
          publishUnretained(mosquitto, 1, _ => "tomato")
          Ingest.run()

          await(raw.dropIndex("payload").toFuture())
          await(raw.deleteMany(Filters.empty()).toFuture())
          Ingest.run() match
            case Left(t)        => fail(s"Expected success, got $t")
            case Right(summary) => assertEquals(summary.countMsgsInserted, 1L, "summary")
        withRaw(mongo)(raw => assertEquals(await(raw.countDocuments().toFuture()), 1L, "inserted msgs"))
        withAudit(mongo)(audit => assertEquals(await(audit.countDocuments().toFuture()), 2L, "audit"))

  test("Ingest - mosquitto is killed mid-run - success result with mqtt reason"):
    withContainers:
      case mongo `and` mosquitto =>
        sys.props("ingestion.max-idle-duration") = "30"
        sys.props("ingestion.max-total-duration") = "30"
        ConfigFactory.invalidateCaches()

        val killer = killAfter(2.seconds)(mosquitto.stop())
        Ingest.run() match
          case Left(t)        => fail(s"Expected success, got $t")
          case Right(summary) => assert(summary.causeOfDemise.isInstanceOf[LostMqttConn], clue(summary))
        await(killer)
        checkAudit(mongo, 0L, 0L, LostMqttConn(RuntimeException("Connection lost")))

  test("Ingest - mongo is killed mid-run - success result with mongo reason"):
    withContainers:
      case mongo `and` mosquitto =>
        sys.props("mongo.connection-str") =
          s"mongodb://${mongo.host}:${mongo.mappedPort(27017)}/?directConnection=true&serverSelectionTimeoutMS=2000"
        sys.props("ingestion.max-idle-duration") = "30"
        sys.props("ingestion.max-total-duration") = "30"
        ConfigFactory.invalidateCaches()

        createSession(mosquitto)
        publishUnretained(mosquitto, 3, i => s"""{"n":$i}""")
        val killer = killAfter(2.seconds):
          mongo.stop()
          publishUnretained(mosquitto, 1, _ => """{"n":99}""")
        Ingest.run() match
          case Left(t)        => fail(s"Expected success, got $t")
          case Right(summary) =>
            assert(summary.causeOfDemise.isInstanceOf[CouldNotInsert], clue(summary))
            assertEquals(summary.countMsgsInserted, 3L)
            assertEquals(summary.countMsgsReceived, 4L)
        await(killer)

  private def publishRetained(mosquitto: GenericContainer, n: Int, payload: Int => String): Unit =
    publishMsg(mosquitto, true, n, payload)

  private def publishUnretained(mosquitto: GenericContainer, n: Int, payload: Int => String): Unit =
    publishMsg(mosquitto, false, n, payload)

  private def publishMsg(mosquitto: GenericContainer, isRetained: Boolean, n: Int, payload: Int => String): Unit =
    val opts = MqttConnectOptions()
    opts.setCleanSession(true)
    val pub = MqttClient(s"tcp://${mosquitto.host}:${mosquitto.mappedPort(1883)}", "test-pub", MemoryPersistence())
    pub.connect(opts)
    (1 to n).foreach: i =>
      val msg = MqttMessage(payload(i).getBytes("UTF-8"))
      msg.setQos(1)
      msg.setRetained(isRetained)
      pub.publish(s"sensors/$i", msg)
    pub.disconnect()
    pub.close()

  private def createSession(mosquitto: GenericContainer): Unit =
    val c =
      MqttClient(s"tcp://${mosquitto.host}:${mosquitto.mappedPort(1883)}", "eldritch-stalker", MemoryPersistence())
    val o = MqttConnectOptions()
    o.setCleanSession(false)

    c.connect(o)
    c.subscribe("sensors/#", 1)
    c.disconnect()
    c.close()

  private def killAfter(delay: FiniteDuration)(action: => Unit): Future[Unit] =
    Future:
      Thread.sleep(delay.toMillis)
      action

  private def await[A](f: scala.concurrent.Future[A]): A = Await.result(f, 10.seconds)

  private def withRaw[A](mongo: MongoDBContainer)(body: MongoCollection[Document] => A): A =
    val client = MongoClient(mongo.replicaSetUrl)
    try body(client.getDatabase(BronzeDb.Name).getCollection(BronzeDb.RawCollectionName))
    finally client.close()

  private def withAudit[A](mongo: MongoDBContainer)(body: MongoCollection[Document] => A): A =
    val client = MongoClient(mongo.replicaSetUrl)
    try body(client.getDatabase(AuditDb.Name).getCollection(AuditDb.IngestionCollectionName))
    finally client.close()

  private def checkAudit(mongo: MongoDBContainer, received: Long, inserted: Long, cause: CauseOfDemise): Unit =
    withAudit(mongo)(audit => assertEquals(await(audit.countDocuments().toFuture()), 1L))
    withAudit(mongo)(audit =>
      val doc = await(audit.find().first().toFuture())
      doc.get("received").map(_.asInt64().getValue) match
        case Some(num) => assertEquals(num, received)
        case None      => fail("Expected received field in audit")

      doc.get("inserted").map(_.asInt64().getValue) match
        case Some(num) => assertEquals(num, inserted)
        case None      => fail("Expected inserted field in audit")

      doc.get("termination").map(_.asString().getValue) match
        case Some(str) => assertEquals(str, cause.label)
        case None      => fail("Expected termination field in audit")

      doc.get("cause").map(_.asString().getValue) match
        case Some(str) => assertEquals(str, cause.causeMessage)
        case None      => fail("Expected cause field in audit"),
    )
