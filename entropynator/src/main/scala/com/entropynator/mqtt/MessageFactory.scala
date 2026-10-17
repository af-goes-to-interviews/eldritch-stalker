package com.entropynator.mqtt

import com.entropynator.domain.Device
import com.entropynator.domain.DeviceId
import com.entropynator.domain.DeviceType
import com.entropynator.domain.DeviceType.ElectromagneticField
import com.entropynator.domain.DeviceType.GeigerCounter
import com.entropynator.domain.DeviceType.Ion
import com.entropynator.domain.DeviceType.Sound
import com.entropynator.domain.DeviceType.Temperature
import com.entropynator.domain.Outcome
import com.entropynator.domain.Outcome.Rejected
import com.entropynator.domain.RejectionReason
import com.entropynator.mqtt.MessageJsonModel
import upickle.default.*
import upickle.write

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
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
        else 1400 / num
      case None => sys.error(property + " system property missing")

  def getFor(device: Device): (Array[Byte], MessageSummaryJsonModel) =
    val now = Instant.now.truncatedTo(ChronoUnit.MILLIS)
    val baseMsg = MessageJsonModel(
      1,
      device.id.value,
      seq(device.id),
      validTimestamp(now, device.tz),
      validMeasurement(device.dType),
    )

    val validSummary =
      MessageSummaryJsonModel(device.id.value, baseMsg.seq.toString, baseMsg.ts, now.toString, Outcome.Accepted.label)
    val rejectedSummary = validSummary.copy(outcome = Rejected.label)

    Random.nextInt(chaosGauge) match
      case 0                                   => malformedPayload(baseMsg, rejectedSummary)
      case 1                                   => brokenSchemaVersion(baseMsg, rejectedSummary)
      case 2                                   => brokenDeviceId(baseMsg, rejectedSummary)
      case 3                                   => brokenSeq(baseMsg, rejectedSummary)
      case 4 | 5 | 6 | 7                       => brokenTs(baseMsg, rejectedSummary, now, device.tz)
      case 8 | 9 | 10                          => brokenMeasurement(baseMsg, rejectedSummary, device.dType)
      case 11 if sequences.contains(device.id) =>
        (
          toJson(baseMsg.copy(seq = sequences.get(device.id).get())),
          rejectedSummary.copy(
            seq = sequences.get(device.id).get().toString,
            reason = RejectionReason.SequenceConflict.label,
          ),
        )
      case 12                                  => multipleBrokens(baseMsg, rejectedSummary, device)
      case 13 if sequences.contains(device.id) =>
        (
          toJson(
            baseMsg.copy(
              schema_version = -1,
              seq = sequences.get(device.id).get(),
              device_id = "potato",
              ts = "tomato",
              measurement = invalidMeasurement(device.dType),
            ),
          ),
          rejectedSummary.copy(
            seq = sequences.get(device.id).get().toString,
            reason = RejectionReason.UnsupportedSchemaVersion.label,
          ),
        )
      case _ => accepted(now, baseMsg, validSummary)

  private def accepted(now: Instant, msg: MessageJsonModel, summary: MessageSummaryJsonModel) =
    Random.nextInt(4) match
      case i if i < 3 => (toJson(msg), summary)
      case 3          =>
        val js = writeJs(msg)
        js.obj("ts") = ujson.Num(now.getEpochSecond)
        (ujson.write(js).getBytes(UTF_8), summary.copy(ts = now.getEpochSecond.toString))

  private def malformedPayload(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
  ): (Array[Byte], MessageSummaryJsonModel) =
    (
      msg.toString.getBytes,
      summary.copy(reason = RejectionReason.MalformedPayload.label),
    )

  private def brokenSchemaVersion(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
  ): (Array[Byte], MessageSummaryJsonModel) =
    val field = "schema_version"

    choice(
      (
        toJson(msg.copy(schema_version = -1)),
        summary.copy(reason = RejectionReason.UnsupportedSchemaVersion.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(reason = RejectionReason.MissingSchemaVersion.label),
      ),
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(reason = RejectionReason.WrongTypeSchemaVersion.label),
      ),
    )

  private def brokenDeviceId(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
  ): (Array[Byte], MessageSummaryJsonModel) =
    val field = "device_id"

    choice(
      (
        toJsonWithNumField(msg, field),
        summary.copy(device_id = null, reason = RejectionReason.WrongTypeDeviceId.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(device_id = null, reason = RejectionReason.MissingDeviceId.label),
      ),
      (toJson(msg.copy(device_id = "potato")), summary.copy(reason = RejectionReason.UnknownDeviceId.label)),
    )
  private def brokenSeq(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
  ): (Array[Byte], MessageSummaryJsonModel) =
    val field = "seq"

    choice(
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(seq = null, reason = RejectionReason.WrongTypeSequence.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(seq = null, reason = RejectionReason.MissingSequence.label),
      ),
      (toJson(msg.copy(seq = -1)), summary.copy(seq = "-1", reason = RejectionReason.OutOfRangeSequence.label)),
    )

  private def brokenTs(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
      now: Instant,
      tz: ZoneId,
  ): (Array[Byte], MessageSummaryJsonModel) =
    val field = "ts"
    val localDateTime = LocalDateTime.ofInstant(now, tz)
    val futureTs =
      ZonedDateTime.ofInstant(now, tz).plus(5, ChronoUnit.YEARS).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME)
    val noOffsetTs = DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(LocalDateTime.now)
    val localTime = DateTimeFormatter.ISO_TIME.format(localDateTime)

    choice(
      (
        toJsonWithoutField(msg, field),
        summary.copy(ts = null, expected_ts = null, reason = RejectionReason.MissingTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = "gibberish")),
        summary.copy(ts = "gibberish", expected_ts = null, reason = RejectionReason.UnparseableTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = DateTimeFormatter.ISO_DATE.format(localDateTime))),
        summary.copy(
          ts = DateTimeFormatter.ISO_DATE.format(localDateTime),
          expected_ts = null,
          reason = RejectionReason.UnparseableTimestamp.label,
        ),
      ),
      (
        toJson(msg.copy(ts = localTime)),
        summary.copy(
          ts = localTime,
          expected_ts = null,
          reason = RejectionReason.UnparseableTimestamp.label,
        ),
      ),
      (
        toJson(msg.copy(ts = "1")),
        summary.copy(ts = "1", expected_ts = null, reason = RejectionReason.OutOfRangeTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = futureTs)),
        summary.copy(ts = futureTs, expected_ts = null, reason = RejectionReason.OutOfRangeTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = noOffsetTs)),
        summary.copy(ts = noOffsetTs, expected_ts = null, reason = RejectionReason.NoOffsetTimestamp.label),
      ),
    )

  private def multipleBrokens(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
      device: Device,
  ): (Array[Byte], MessageSummaryJsonModel) =
    choice(
      (
        toJson(msg.copy(schema_version = -1, ts = "potato")),
        summary.copy(reason = RejectionReason.UnsupportedSchemaVersion.label),
      ),
      (
        toJsonWithoutField(msg.copy(ts = "potato"), "seq"),
        summary.copy(ts = "potato", expected_ts = null, reason = RejectionReason.MissingSequence.label),
      ),
      (
        toJsonWithoutField(msg.copy(measurement = invalidMeasurement(device.dType)), "ts"),
        summary.copy(ts = null, expected_ts = null, reason = RejectionReason.MissingTimestamp.label),
      ),
      (
        toJsonWithoutField(msg.copy(device_id = "=^.^=", measurement = invalidMeasurement(device.dType)), "ts"),
        summary.copy(device_id = "=^.^=", ts = null, expected_ts = null, reason = RejectionReason.UnknownDeviceId.label),
      ),
      (
        toJson(
          msg.copy(
            schema_version = -1,
            device_id = "potato",
            ts = "tomato",
            measurement = invalidMeasurement(device.dType),
          ),
        ),
        summary.copy(
          device_id = "potato",
          ts = "tomato",
          expected_ts = null,
          reason = RejectionReason.UnsupportedSchemaVersion.label,
        ),
      ),
    )

  private def brokenMeasurement(
      msg: MessageJsonModel,
      summary: MessageSummaryJsonModel,
      deviceType: DeviceType,
  ): (Array[Byte], MessageSummaryJsonModel) =
    val field = "measurement"

    choice(
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(reason = RejectionReason.WrongTypeMeasurement.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(reason = RejectionReason.MissingMeasurement.label),
      ),
      (
        toJson(msg.copy(measurement = invalidMeasurement(deviceType))),
        summary.copy(reason = RejectionReason.OutOfRangeMeasurement.label),
      ),
    )

  private def choice(options: (Array[Byte], MessageSummaryJsonModel)*) =
    options(Random.nextInt(options.length))

  private def toJson(msg: MessageJsonModel): Array[Byte] = write(msg).getBytes(UTF_8)

  private def toJsonWithoutField(msg: MessageJsonModel, field: String): Array[Byte] =
    ujson.write(writeJs(msg).obj.remove(field)).getBytes(UTF_8)

  private def toJsonWithPotatoField(msg: MessageJsonModel, field: String): Array[Byte] =
    val js = writeJs(msg)
    js.obj(field) = ujson.Str("potato")
    ujson.write(js).getBytes(UTF_8)

  private def toJsonWithNumField(msg: MessageJsonModel, field: String): Array[Byte] =
    val js = writeJs(msg)
    js.obj(field) = ujson.Num(5)
    ujson.write(js).getBytes(UTF_8)

  private def validTimestamp(now: Instant, tz: ZoneId): String =
    Random.nextInt(3) match
      case 0 => now.toString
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
