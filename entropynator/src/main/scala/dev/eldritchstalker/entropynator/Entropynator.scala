package dev.eldritchstalker.entropynator

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino
import dev.eldritchstalker.devicerino.FleetRegistryOps
import dev.eldritchstalker.devicerino.FleetRegistryOps.FleetRegistry
import dev.eldritchstalker.devicerino.domain.Device
import dev.eldritchstalker.devicerino.domain.DeviceType
import dev.eldritchstalker.entropynator.mqtt.MessageFactory
import dev.eldritchstalker.entropynator.mqtt.Publisher
import dev.eldritchstalker.entropynator.summary.SummaryWriter
import org.eclipse.paho.client.mqttv3.MqttException

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.util.Try

object Entropynator extends LazyLogging:
  private val scheduler = Executors.newScheduledThreadPool(DeviceType.values.length)

  @main
  def main(): Unit =
    Runtime.getRuntime.addShutdownHook(new Thread(() => shutdown(), "entropynator-shutdown"))

    FleetRegistryOps.load(fleetRegistryPath) match
      case Left(problem)  => logger.error(s"Unexpected problem: ", problem)
      case Right(devices) =>
        logger.info("Starting the publisher and the scheduler")
        start(devices)
        logger.info("Publisher and scheduler started")

  private def start(devices: FleetRegistry): Unit =
    logger.info(s"Using chaos gauge: ${MessageFactory.chaosGauge}")

    Publisher.connect()

    DeviceType.values.foreach: deviceType =>
      devices.findByType(deviceType) match
        case Some(d) =>
          scheduler.scheduleAtFixedRate(
            () => publishMessages(d),
            deviceType.ordinal * 3,
            deviceType.publish.interval.length,
            TimeUnit.SECONDS,
          )
        case None => logger.warn(s"You've got no $deviceType devices configured!")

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

    SummaryWriter.write()
    logger.info("Wrote the summary")

    logger.info("Shutdown preparation completed")

  private def publishMessages(devices: List[Device]): Unit =
    devices.foreach: device =>
      Try {
        val (msg, s) = MessageFactory.getFor(device)
        Publisher.publish(msg, device.dType.publish.topic)
        SummaryWriter.add(s)
      }.toEither match
        case Left(problem) =>
          logger.error(
            s"Device ${device.id} could not publish to ${device.dType.publish.topic} because ${problem.getMessage}",
            problem,
          )
        case _ => ()

  private val fleetRegistryPath: Path =
    val property = "entropynator.fleet.registry"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if Files.isReadable(path) then path
        else sys.error(s"$property system property $path is unreadable")
      case None => sys.error(property + " system property missing")
