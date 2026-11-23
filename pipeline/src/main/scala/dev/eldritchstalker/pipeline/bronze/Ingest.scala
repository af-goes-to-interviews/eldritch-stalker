package dev.eldritchstalker.pipeline.bronze

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise.CouldNotInsert
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise.IdleExceeded
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise.LostMqttConn
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise.TotalDurationExceeded
import dev.eldritchstalker.pipeline.bronze.kit.RunSummary
import dev.eldritchstalker.pipeline.bronze.source.MqttSubscriber
import dev.eldritchstalker.pipeline.config.IngestionConfig
import dev.eldritchstalker.pipeline.domain.AuditDb
import dev.eldritchstalker.pipeline.domain.BronzeDb
import dev.eldritchstalker.pipeline.domain.IngestionTrouble
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.MqttCallback
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.mongodb.scala.Document
import org.mongodb.scala.MongoClient
import org.mongodb.scala.SingleObservableFuture
import org.mongodb.scala.bson.BsonInt64
import pureconfig.ConfigSource

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.Date
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Await
import scala.concurrent.Promise
import scala.concurrent.duration.DurationInt
import scala.util.Success
import scala.util.control.NonFatal

object Ingest extends LazyLogging:
  private case class Outsiders(mqttClient: MqttSubscriber, mongoClient: MongoClient)
  private class State(val batchId: Long):
    val counterReceived = AtomicLong(0)
    val counterInserted = AtomicLong(0)
    val latestActivityMarker = AtomicLong(System.nanoTime())
    val firstActivityMarker = AtomicLong(System.nanoTime())

    private val termination = Promise[CauseOfDemise]()
    def terminatedByMongo(cause: Throwable): Unit = termination.tryComplete(Success(CouldNotInsert(cause)))
    def terminatedByMqtt(cause: Throwable): Unit = termination.tryComplete(Success(LostMqttConn(cause)))
    def terminatedByDuration(cause: CauseOfDemise): Unit = termination.tryComplete(Success(cause))
    def isTerminated: Boolean = termination.isCompleted
    def terminatedBy: CauseOfDemise = termination.future.value.flatMap(_.toOption).getOrElse(IdleExceeded)

  private val AllSensors = "sensors/#"

  def run(batchId: Long): Either[IngestionTrouble, RunSummary] =
    val state = State(batchId)

    configure().flatMap: cfg =>
      getReady(cfg, state).flatMap: outsiders =>
        val executed = execute(cfg, state, outsiders)
        cleanUpMqtt(outsiders.mqttClient)
        val summary = finalise(outsiders.mongoClient, state)
        cleanUpMongo(outsiders.mongoClient)
        executed.map(_ => summary)

  private def configure(): Either[IngestionTrouble, IngestionConfig] =
    ConfigSource.default.load[IngestionConfig] match
      case Left(problem) =>
        logger.error(s"Could not complete step: ingestion - configure: ${problem.prettyPrint()}")
        Left(IngestionTrouble(problem.prettyPrint()))
      case Right(cfg) =>
        logger.info(s"Loaded ingest config: $cfg")
        Right(cfg)

  private def getReady(config: IngestionConfig, state: State): Either[IngestionTrouble, Outsiders] =
    getMongoClientReady(config, state).flatMap: mongo =>
      getMqttClientReady(config, state, mongo) match
        case Right(mqtt) => Right(Outsiders(mqtt, mongo))
        case Left(t)     =>
          cleanUpMongo(mongo)
          Left(t)

  private def getMqttClientReady(
      config: IngestionConfig,
      state: State,
      mongoClient: MongoClient,
  ): Either[IngestionTrouble, MqttSubscriber] =
    try
      val client = MqttSubscriber(config.mqtt)
      client.configure(mqttCallback(state, mongoClient))
      client.connect()

      Right(client)
    catch
      case NonFatal(e) =>
        logAndLeft("Could not complete step: ingestion - get mqtt client ready", e)

  private def mqttCallback(state: State, mongoClient: MongoClient) =
    new MqttCallback:
      override def messageArrived(topic: String, message: MqttMessage): Unit =
        state.counterReceived.incrementAndGet()

        logger.debug(
          s"Received msg id=${message.getId} isDuplicate=${message.isDuplicate} isRetained=${message.isRetained} ",
        )
        try
          val insertResult = Await.result(
            mongoClient
              .getDatabase(BronzeDb.Name)
              .getCollection(BronzeDb.RawCollectionName)
              .insertOne(
                Document(
                  "batch_id" -> BsonInt64(state.batchId),
                  "topic" -> topic,
                  "received_at" -> Instant.now().toEpochMilli,
                  "payload" -> String(message.getPayload, UTF_8),
                ),
              )
              .toFuture(),
            5.seconds,
          )

          if insertResult.wasAcknowledged() then
            state.counterInserted.incrementAndGet()
            state.latestActivityMarker.set(System.nanoTime())
            logger.debug(s"Insert OK, id = ${insertResult.getInsertedId}") // TODO: switch to trace
          else
            state.terminatedByMongo(IllegalStateException("Mongo insert not ack"))
            throw IllegalStateException("Mongo insert not ack")
        catch
          case NonFatal(e) =>
            state.terminatedByMongo(e)
            throw e

      override def connectionLost(cause: Throwable): Unit =
        logger.warn("MQTT connection lost", cause)
        state.terminatedByMqtt(cause)

      override def deliveryComplete(token: IMqttDeliveryToken): Unit =
        logger.trace(s"Delivery done for ${token.getMessage}")

  private def getMongoClientReady(config: IngestionConfig, state: State): Either[IngestionTrouble, MongoClient] =
    try
      logger.info(s"Connecting to ${config.mongo}")
      val client = MongoClient(config.mongo.connectionStr)
      Await.result(client.getDatabase(BronzeDb.Name).runCommand(Document("ping" -> 1)).toFuture(), 5.seconds)
      logger.info(s"Connected to ${config.mongo}: ${client.getClusterDescription.getShortDescription}")

      Right(client)
    catch
      case NonFatal(e) =>
        state.terminatedByMongo(e)
        logAndLeft("Could not complete step: ingestion - get MongoDB client ready", e)

  private def execute(
      config: IngestionConfig,
      state: State,
      outsiders: Outsiders,
  ): Either[IngestionTrouble, Unit] =
    def hasExceededMaxIdle =
      System.nanoTime() - state.latestActivityMarker.get() > config.ingestion.maxIdleDuration.seconds.toNanos
    def hasExceededMaxTotal =
      System.nanoTime() - state.firstActivityMarker.get() > config.ingestion.maxTotalDuration.seconds.toNanos
    def spin(): Unit =
      while !state.isTerminated && !hasExceededMaxIdle && !hasExceededMaxTotal do
        logger.debug("ZzZ") // TODO: remove this after troubleshooting
        Thread.sleep(100)

      if hasExceededMaxIdle then state.terminatedByDuration(IdleExceeded)
      else if hasExceededMaxTotal then state.terminatedByDuration(TotalDurationExceeded)

    logger.info(s"Subscribing to $AllSensors topic")
    state.firstActivityMarker.set(System.nanoTime())
    state.latestActivityMarker.set(System.nanoTime())

    try
      outsiders.mqttClient.subscribe(AllSensors)
      spin()

      logger.info(
        s"Finished processing messages. Got ${state.counterReceived.get()} messages and inserted ${state.counterInserted.get()}",
      )
      Right(())
    catch
      case NonFatal(e) =>
        state.terminatedByMqtt(e)
        logAndLeft("Could not complete step: ingestion - execute", e)

  private def finalise(mongoClient: MongoClient, state: State): RunSummary =
    try
      Await.result(
        mongoClient
          .getDatabase(AuditDb.Name)
          .getCollection(AuditDb.IngestionCollectionName)
          .insertOne(
            Document(
              "batch_id" -> state.batchId,
              "insert_ts" -> Date.from(Instant.now()),
              "received" -> state.counterReceived.get(),
              "inserted" -> state.counterInserted.get(),
              "termination" -> state.terminatedBy.label,
              "cause" -> state.terminatedBy.causeMessage,
            ),
          )
          .toFuture(),
        5.seconds,
      )
    catch case NonFatal(e) => logger.error("Could not persist audit", e)
    RunSummary(state.batchId, state.counterReceived.get(), state.counterInserted.get(), state.terminatedBy)

  private def cleanUpMqtt(mqtt: MqttSubscriber): Unit =
    try
      mqtt.disconnect()
      logger.info("MQTT client disconnected")
    catch case NonFatal(e) => logger.error("Could not complete step: ingestion - clean up MQTT client", e)

  private def cleanUpMongo(mongoClient: MongoClient): Unit =
    try
      mongoClient.close()
      logger.info("MongoDB client disconnected")
    catch case NonFatal(e) => logger.error("Could not complete step: ingestion - clean up MongoDB client", e)
    logger.info("Successful clean up")

  private def logAndLeft(msg: String, t: Throwable): Either[IngestionTrouble, Nothing] =
    logger.error(msg, t)
    Left(IngestionTrouble(s"$msg: ${t.getMessage}"))
