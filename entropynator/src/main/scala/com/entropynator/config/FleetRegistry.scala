package com.entropynator.config

import com.entropynator.domain.Device
import com.entropynator.domain.DeviceId
import com.entropynator.domain.DeviceType
import com.entropynator.domain.Latitude
import com.entropynator.domain.Longitude
import com.typesafe.scalalogging.LazyLogging
import upickle.read

import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.ZoneId
import java.util.HexFormat
import scala.util.Try

object FleetRegistry extends LazyLogging:

  private val fleetRegistryPath: Path =
    val property = "entropynator.fleet.registry"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if Files.isReadable(path) then path
        else sys.error(s"$property system property $path is unreadable")
      case None => sys.error(property + " system property missing")

  private def toDevice(typeName: String, jsonDevice: DeviceJsonModel): Either[String, Device] =
    for
      t <- Try(DeviceType.valueOf(typeName)).toEither.left.map(_ => s"Unknown device type $typeName")
      id <- DeviceId.from(jsonDevice.device_id)
      lat <- Latitude.from(jsonDevice.latitude)
      lg <- Longitude.from(jsonDevice.longitude)
    yield Device(t, id, lat, lg, ZoneId.of(jsonDevice.tz))

  private def parse(rawDevices: Map[String, List[DeviceJsonModel]]): List[Either[DeviceValidationFailure, Device]] =
    (for
      (deviceType, entries) <- rawDevices
      (device, idx) <- entries.zipWithIndex
    yield toDevice(deviceType, device).left.map(problem => DeviceValidationFailure(deviceType, idx, problem))).toList

  lazy val fleet: Either[FleetRegistryException, Map[DeviceType, List[Device]]] =
    def sha256File(bytes: Array[Byte]): String =
      HexFormat
        .of()
        .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

    val bytes = Files.readAllBytes(fleetRegistryPath)
    val registryFile = String(bytes)

    if registryFile.isBlank then Left(FleetRegistryException(s"Fleet registry file $fleetRegistryPath is empty"))
    else
      logger.info(s"Loading IoT fleet registry from $fleetRegistryPath, with SHA-256 of ${sha256File(bytes)}")

      Try(read[FleetRegistryJsonModel](registryFile)).toEither match
        case Right(raw) =>
          val devices = parse(raw.devices)
          val parted = devices.partition(_.isLeft)

          val validDevices = parted._2.collect { case Right(value) => value }
          val problems: List[ValidationFailure] = parted._1.collect { case Left(p) => p } ++
            validDevices
              .groupBy(_.id)
              .filter((deviceId, devices) => devices.size > 1)
              .map((deviceId, devices) => DeviceIdDuplicationFailure(deviceId, devices.size))

          if problems.isEmpty then Right(validDevices.groupBy(_.dType))
          else
            problems.foreach(p => logger.error(p.msg))
            Left(FleetRegistryException(s"Found ${problems.size} validation problems in the fleet registry"))

        case Left(exc) => Left(FleetRegistryException(s"Couldn't read the fleet registry: ${exc.getMessage}"))
