package com.entropynator.mqtt

import com.entropynator.config.MessageJsonModel
import com.entropynator.domain.{ Device, DeviceId, DeviceType }
import com.entropynator.domain.DeviceType.{ ElectromagneticField, GeigerCounter, Ion, Sound, Temperature }
import upickle.write

import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.{ Clock, Instant, ZoneId }
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.util.Random

object MessageFactory:
  private val sequences = ConcurrentHashMap[DeviceId, AtomicLong]

  private def seq(deviceId: DeviceId): Long = sequences.computeIfAbsent(deviceId, _ => AtomicLong(0)).incrementAndGet()

  def getFor(device: Device): String =
    write(
      MessageJsonModel(
        schema_version = 1,
        device.id.value,
        seq(device.id),
        validTimestamp(Instant.now.truncatedTo(ChronoUnit.MILLIS), device.tz),
        validMeasurement(device.dType),
      ),
    )

  private def validTimestamp(now: Instant, tz: String): String =
    Random.nextInt(3) match
      case 0 => now.toString // TODO: this one has to be logged as "expected"
      case 1 => now.getEpochSecond.toString
      case 2 => DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(now.atZone(ZoneId.of(tz)))

  private def validMeasurement(deviceType: DeviceType): Float =
    val minInclusive: Float = deviceType match
      case Temperature          => -40
      case ElectromagneticField => 0.01f
      case Ion                  => 10
      case Sound                => 20
      case GeigerCounter        => 0.02f

    val maxExclusive: Float = deviceType match
      case Temperature          => 85
      case ElectromagneticField => 100
      case Ion                  => 2_000_000
      case Sound                => 120
      case GeigerCounter        => 5

    Random.between(minInclusive, maxExclusive)
