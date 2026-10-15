package com.entropynator.mqtt

import com.entropynator.config.MessageJsonModel
import com.entropynator.domain.Device
import com.entropynator.domain.DeviceId
import com.entropynator.domain.DeviceType
import com.entropynator.domain.DeviceType.ElectromagneticField
import com.entropynator.domain.DeviceType.GeigerCounter
import com.entropynator.domain.DeviceType.Ion
import com.entropynator.domain.DeviceType.Sound
import com.entropynator.domain.DeviceType.Temperature
import upickle.write

import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.util.Random

object MessageFactory:
  private val sequences = ConcurrentHashMap[DeviceId, AtomicLong]

  private def seq(deviceId: DeviceId): Long = sequences.computeIfAbsent(deviceId, _ => AtomicLong(0)).incrementAndGet()

  lazy val chaosGauge: Int =
    val property = "entropynator.chaos.percentage"

    sys.props.get(property) match
      case Some(str) =>
        val num = str.trim.toIntOption.getOrElse(sys.error(s"$property system property $str must be an integer"))
        if num <= 0 || num > 100 then sys.error(s"$property system property $str must be in interval [1, 100]")
        else 1100 / num
      case None => sys.error(property + " system property missing")

  def getFor(device: Device): String =
    val now = Instant.now.truncatedTo(ChronoUnit.MILLIS)
    val validMsg = MessageJsonModel(
      1,
      device.id.value,
      seq(device.id),
      validTimestamp(now, device.tz),
      validMeasurement(device.dType),
    )

    val msg = Random.nextInt(chaosGauge) match
      case 0             => validMsg.copy(schema_version = invalidSchemaVersion)
      case 1             => validMsg.copy(device_id = invalidDeviceId)
      case 2             => validMsg.copy(seq = invalidSeq)
      case 3 | 4 | 5 | 6 => validMsg.copy(ts = invalidTs(now, device.tz))
      case 7 | 8 | 9     => validMsg.copy(measurement = invalidMeasurement(device.dType))
      case 10            => validMsg.copy(seq = duplicateSeq(device.id))
      case _             => validMsg

    write(msg)

  private def validTimestamp(now: Instant, tz: ZoneId): String =
    Random.nextInt(3) match
      case 0 => now.toString // TODO: this one has to be logged as "expected"
      case 1 => now.getEpochSecond.toString
      case 2 => DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(now.atZone(tz))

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

  private def invalidSchemaVersion: Int = -1

  private def invalidDeviceId: String =
    Seq(null, "", "-1")(Random.nextInt(3))

  private def invalidSeq: Long = -1

  private def duplicateSeq(deviceId: DeviceId): Long =
    seq(deviceId) - 1

  private def invalidTs(now: Instant, tz: ZoneId): String =
    val localDateTime = LocalDateTime.ofInstant(now, tz)

    val options = Seq(
      null,
      "",
      "test",
      "123",
      "-1",
      DateTimeFormatter.ISO_DATE.format(LocalDate.ofInstant(now, tz)),
      DateTimeFormatter.ISO_TIME.format(localDateTime),
      DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(localDateTime),
      ZonedDateTime.ofInstant(now, tz).plus(5, ChronoUnit.YEARS).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME),
      ZonedDateTime.ofInstant(now, tz).minus(5, ChronoUnit.YEARS).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME),
    )

    options(Random.nextInt(options.length))

  private type Bounds = (Float, Float)

  private val invalidRanges: Map[DeviceType, (Bounds, Bounds)] =
    Map(
      Temperature -> ((-100f, -40f), (85f, 100f)),
      ElectromagneticField -> ((-5f, 0.01f), (100f, 500f)),
      Ion -> ((-5f, 10f), (2_000_000f, 5_000_000f)),
      Sound -> ((-5f, 20f), (120f, 250f)),
      GeigerCounter -> ((-5f, 0.02f), (5f, 36f)),
    )

  private def invalidMeasurement(deviceType: DeviceType): Float =
    val (lo, hi) = invalidRanges(deviceType)
    val choice = if Random.nextBoolean() then lo else hi

    Random.between(choice._1, choice._2)
