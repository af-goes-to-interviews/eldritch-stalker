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
import scala.concurrent.duration.DurationInt
import scala.util.control.NonFatal

object Ingest extends LazyLogging:
  private case class Outsiders(mqttClient: MqttSubscriber, mongoClient: MongoClient)

  private val AllSensors = "sensors/#"
  private val BronzeDb = "bronze"
  private val counter = new AtomicInteger(0)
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
      mqttClient <- getMqttClientReady(config)
      mongoClient <- getMongoClientReady(config)
    yield Outsiders(mqttClient, mongoClient)

  private def getMqttClientReady(config: IngestionConfig): Either[IngestionTrouble, MqttSubscriber] =
    val client = MqttSubscriber(config.mqtt)
    client.configure(new MqttCallback:
      override def messageArrived(topic: String, message: MqttMessage): Unit =
        try
          logger.info(
            s"Got msg ${message.getId} qos ${message.getQos}, is dupe = ${message.isDuplicate}, is retained = ${message.isRetained}" +
              s" counter is: ${counter.incrementAndGet()}",
          )
          // TODO: rm counter after debugging
          // TODO: get batchID from Airflow (and document it)
          val persistMe =
            upickle.write(BronzeRecordDto(topic, 1L, Instant.now().toEpochMilli, String(message.getPayload, UTF_8)))
          logger.info(s"Going to persist $persistMe!")
        finally latestActivityMarker.set(System.nanoTime())

      override def connectionLost(cause: Throwable): Unit =
        logger.warn("MQTT connection lost", cause)

      override def deliveryComplete(token: IMqttDeliveryToken): Unit = ())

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

      while System.nanoTime() - latestActivityMarker.get() < idle && System.nanoTime() < deadline do Thread.sleep(100)

      Right(())
    catch
      case NonFatal(e) =>
        logAndLeft("Could not complete step: ingestion - execute", e)

  private def cleanUp(outsiders: Outsiders): Unit =
    try
      outsiders.mqttClient.disconnect()
      outsiders.mongoClient.close()
      logger.info("Successful clean up")
    catch case NonFatal(e) => logger.error("Could not complete step: ingestion - clean up", e)

  private def logAndLeft(msg: String, t: Throwable): Either[IngestionTrouble, Nothing] =
    logger.error(msg, t)
    Left(IngestionTrouble(s"$msg: ${t.getMessage}"))
