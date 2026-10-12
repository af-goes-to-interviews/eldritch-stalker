package com.entropynator

import com.entropynator.config.FleetRegistry
import com.entropynator.domain.Device
import com.entropynator.domain.DeviceType
import com.entropynator.mqtt.Publisher
import com.typesafe.scalalogging.LazyLogging
import org.eclipse.paho.client.mqttv3.MqttException

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.util.Try

object Entropynator extends LazyLogging:
  private val scheduler = Executors.newScheduledThreadPool(DeviceType.values.length)

  private def start(devices: Map[DeviceType, List[Device]]): Unit =
    Publisher.connect()

    DeviceType.values.foreach: deviceType =>
      scheduler.scheduleAtFixedRate(
        () => publishMessages(devices(deviceType), deviceType),
        deviceType.ordinal * 3,
        deviceType.publishInterval.length,
        TimeUnit.SECONDS,
      )

  private def shutdown(): Unit =
    logger.info("Shutting down Entropynator")

    scheduler.shutdown()

    try if !scheduler.awaitTermination(5, TimeUnit.SECONDS) then scheduler.shutdownNow()
    catch
      case e: InterruptedException =>
        scheduler.shutdownNow()
        Thread.currentThread().interrupt()

    logger.info("Scheduler terminated")

    try
      Publisher.disconnect()
      logger.info("MQTT publisher disconnected")
    catch
      case e: MqttException =>
        logger.error("Error shutting down MQTT publisher", e)

  private def publishMessages(devices: List[Device], deviceType: DeviceType): Unit =
    devices.foreach: device =>
      Try(Publisher.publish("Hello from Scala!", device.deviceType.publishTopic)).toEither match
        case Left(problem) =>
          logger.warn(s"Could not publish to ${device.deviceType.publishTopic} for device ${device.deviceId}")
        case _ => ()

  @main
  def main(): Unit =
    Runtime.getRuntime.addShutdownHook(new Thread(() => shutdown(), "entropynator-shutdown"))

    FleetRegistry.fleet match
      case Left(problem)  => logger.error(s"PROBLEM!! $problem")
      case Right(devices) =>
        logger.info("Starting the publisher and the scheduler")
        start(devices)
        logger.info("Publisher and scheduler started")
