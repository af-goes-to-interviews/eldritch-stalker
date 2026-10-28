package dev.eldritchstalker.pipeline.bronze

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.source.MqttSubscriber
import dev.eldritchstalker.pipeline.config.IngestionConfig
import dev.eldritchstalker.pipeline.domain.BronzeRecordDto
import dev.eldritchstalker.pipeline.domain.IngestionTrouble
import dev.eldritchstalker.pipeline.domain.Trouble
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.MqttCallback
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.mongodb.scala.Document
import org.mongodb.scala.MongoClient
import org.mongodb.scala.SingleObservableFuture
import pureconfig.ConfigSource

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.util.{ Failure, Random, Success }
import scala.util.control.NonFatal

object Ingest extends LazyLogging:
  private case class Outsiders(mqttClient: MqttSubscriber, mongoClient: MongoClient)

  private val AllSensors = "sensors/#"
  private val BronzeDb = "bronze"
  private val CollectionName = "raw_messages"
  private val counterInserts = AtomicLong(0)
  private val counterAllMsgs = AtomicLong(0)
  private val latestActivityMarker = AtomicLong(System.nanoTime())

  def run(): Either[Trouble, Unit] =
    configure().flatMap: cfg =>
      getReady(cfg).flatMap: outsiders =>
        try execute(cfg, outsiders)
        finally cleanUp(outsiders)

  private def configure(): Either[IngestionTrouble, IngestionConfig] =
    ConfigSource.default.load[IngestionConfig] match
      case Left(problem) =>
        logger.error(s"Could not complete step: ingestion - configure: ${problem.prettyPrint()}")
        Left(IngestionTrouble(problem.prettyPrint()))
      case Right(cfg) =>
        logger.info(s"Loaded ingest config: $cfg")
        Right(cfg)

  private def getReady(config: IngestionConfig): Either[IngestionTrouble, Outsiders] =
    for
      mongoClient <- getMongoClientReady(config)
      mqttClient <- getMqttClientReady(config, mongoClient)
    yield Outsiders(mqttClient, mongoClient)

  private def getMqttClientReady(
      config: IngestionConfig,
      mongoClient: MongoClient,
  ): Either[IngestionTrouble, MqttSubscriber] =
    val client = MqttSubscriber(config.mqtt)
    client.configure(new MqttCallback:
      override def messageArrived(topic: String, message: MqttMessage): Unit =
        counterAllMsgs.incrementAndGet()

        try
          // TODO: get batchID from Airflow (and document it)
          val bronzeDto =
            upickle.write(BronzeRecordDto(topic, -1L, Instant.now().toEpochMilli, String(message.getPayload, UTF_8)))
          logger.trace(
            s"Received msg isDuplicate=${message.isDuplicate} isRetained=${message.isRetained}, transformed into: $bronzeDto",
          )

          val insertResult = Await.result(
            mongoClient
              .getDatabase(BronzeDb)
              .getCollection(CollectionName)
              .insertOne(Document(bronzeDto))
              .toFuture(),
            5.seconds,
          )

          if insertResult.wasAcknowledged() then
            counterInserts.incrementAndGet()
            logger.trace(s"Insert OK, id = ${insertResult.getInsertedId}")
          else throw IllegalStateException("Mongo insert not ack")

        finally latestActivityMarker.set(System.nanoTime())

      override def connectionLost(cause: Throwable): Unit =
        logger.warn("MQTT connection lost", cause)

      override def deliveryComplete(token: IMqttDeliveryToken): Unit =
        logger.trace(s"Delivery done for ${token.getMessage}"))

    try
      client.connect()
      Right(client)
    catch
      case NonFatal(e) =>
        logAndLeft("Could not complete step: ingestion - get mqtt client ready", e)

  private def getMongoClientReady(config: IngestionConfig): Either[IngestionTrouble, MongoClient] =
    try
      logger.info(s"Connecting to ${config.mongo}")
      val client = MongoClient(config.mongo.connectionStr)
      Await.result(client.getDatabase(BronzeDb).runCommand(Document("ping" -> 1)).toFuture(), 5.seconds)
      logger.info(s"Connected to ${config.mongo}: ${client.getClusterDescription.getShortDescription}")
      Right(client)
    catch case NonFatal(e) => logAndLeft("Could not complete step: ingestion - get mongo client ready", e)

  private def execute(config: IngestionConfig, outsiders: Outsiders): Either[IngestionTrouble, Unit] =
    logger.info(s"Subscribing to $AllSensors topic")
    try
      outsiders.mqttClient.subscribe(AllSensors)

      val idle = config.ingestion.maxIdleDuration.seconds.toNanos
      val deadline = System.nanoTime() + config.ingestion.maxTotalDuration.seconds.toNanos
      latestActivityMarker.set(System.nanoTime())

      while System.nanoTime() - latestActivityMarker.get() < idle && System.nanoTime() < deadline do
        logger.debug("Zzz")
        Thread.sleep(100)

      logger.info(
        s"Finished processing messages. Got ${counterAllMsgs.get()} messages and inserted ${counterInserts.get()}",
      )

      Right(())
    catch
      case NonFatal(e) =>
        logAndLeft("Could not complete step: ingestion - execute", e)

  private def cleanUp(outsiders: Outsiders): Unit =
    try
      outsiders.mqttClient.disconnect()
      logger.info("MQTT client disconnected")
      outsiders.mongoClient.close()
      logger.info("MongoDB client disconnected")
      logger.info("Successful clean up")
    catch case NonFatal(e) => logger.error("Could not complete step: ingestion - clean up", e)

  private def logAndLeft(msg: String, t: Throwable): Either[IngestionTrouble, Nothing] =
    logger.error(msg, t)
    Left(IngestionTrouble(s"$msg: ${t.getMessage}"))
