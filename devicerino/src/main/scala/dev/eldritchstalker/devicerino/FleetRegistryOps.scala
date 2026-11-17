package dev.eldritchstalker.devicerino

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.devicerino.domain.*
import upickle.default.ReadWriter.join
import upickle.read

import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.ZoneId
import java.util.HexFormat
import scala.util.Try

object FleetRegistryOps extends LazyLogging:

  final case class FleetRegistry(devices: Map[DeviceType, List[Device]]):
    def findByType(dt: DeviceType): Option[List[Device]] =
      devices.get(dt)

    def findById(deviceId: String): Option[Device] =
      devices.values.flatten.find(d => d.id.value == deviceId)

    def toRows: List[DeviceRow] =
      devices.valuesIterator.flatten
        .map(DeviceRow.from)
        .toList

    def all: List[Device] =
      devices.values.flatten.toList

  def load(path: Path): Either[FleetRegistryTrouble, FleetRegistry] =
    def sha256File(bytes: Array[Byte]): String =
      HexFormat
        .of()
        .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

    val bytes = Files.readAllBytes(path)
    val registryFile = String(bytes)

    if registryFile.isBlank then Left(FleetRegistryTrouble(s"Fleet registry file $path is empty"))
    else
      logger.info(s"Loading IoT fleet registry from $path, with SHA-256 of ${sha256File(bytes)}")

      Try(read[FleetRegistryDto](registryFile)).toEither match
        case Right(raw) =>
          val devices = parse(raw.devices)
          val parted = devices.partition(_.isLeft)

          val validDevices = parted._2.collect { case Right(value) => value }
          val problems: List[ValidationFailure] = parted._1.collect { case Left(p) => p } ++
            validDevices
              .groupBy(_.id)
              .filter((deviceId, devices) => devices.size > 1)
              .map((deviceId, devices) => DeviceIdDuplicationFailure(deviceId, devices.size))

          if problems.isEmpty then Right(FleetRegistry(validDevices.groupBy(_.dType)))
          else
            problems.foreach(p => logger.error(p.msg))
            Left(FleetRegistryTrouble(s"Found ${problems.size} validation problems in the fleet registry"))

        case Left(exc) =>
          logger.error("Couldn't read the fleet registry", exc)
          Left(FleetRegistryTrouble(s"Couldn't read the fleet registry: ${exc.getMessage}"))

  private def toDevice(typeName: String, jsonDevice: DeviceDto): Either[String, Device] =
    for
      t <- Try(DeviceType.valueOf(typeName)).toEither.left.map(_ => s"Unknown device type $typeName")
      id <- DeviceId.from(jsonDevice.device_id)
      lat <- Latitude.from(jsonDevice.latitude)
      lg <- Longitude.from(jsonDevice.longitude)
    yield Device(t, id, lat, lg, ZoneId.of(jsonDevice.tz))

  private def parse(rawDevices: Map[String, List[DeviceDto]]): List[Either[DeviceValidationFailure, Device]] =
    (for
      (deviceType, entries) <- rawDevices
      (device, idx) <- entries.zipWithIndex
    yield toDevice(deviceType, device).left.map(problem => DeviceValidationFailure(deviceType, idx, problem))).toList
