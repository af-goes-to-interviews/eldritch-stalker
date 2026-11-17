package dev.eldritchstalker.entropynator.mqtt

import dev.eldritchstalker.devicerino.domain.Device
import dev.eldritchstalker.devicerino.domain.DeviceId
import dev.eldritchstalker.devicerino.domain.DeviceType
import dev.eldritchstalker.entropynator.domain.Outcome
import dev.eldritchstalker.entropynator.domain.Outcome.Rejected
import dev.eldritchstalker.entropynator.domain.RejectionReason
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

import RejectionReason.*

object MessageFactory:
  private val TsFormat = "yyyy-MM-dd'T'HH:mm:ssXXX"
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

  def getFor(device: Device): (Array[Byte], MessageSummaryDto) =
    val now = Instant.now.truncatedTo(ChronoUnit.SECONDS)
    val baseMsg = MessageDto(
      1,
      device.id.value,
      seq(device.id),
      validTimestamp(now, device.tz),
      validMeasurement(device.dType),
    )

    val validSummary =
      MessageSummaryDto(device.id.value, baseMsg.seq.toString, baseMsg.ts, now.toString, Outcome.Accepted.label)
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
            reason = SequenceConflict.label,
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
            reason = UnsupportedSchemaVersion.label,
          ),
        )
      case _ => accepted(now, baseMsg, validSummary)

  private def accepted(now: Instant, msg: MessageDto, summary: MessageSummaryDto) =
    Random.nextInt(4) match
      case i if i < 3 => (toJson(msg), summary)
      case 3          =>
        val js = writeJs(msg)
        js.obj("ts") = ujson.Num(now.getEpochSecond)
        (ujson.write(js).getBytes(UTF_8), summary.copy(ts = now.getEpochSecond.toString))

  private def malformedPayload(msg: MessageDto, summary: MessageSummaryDto): (Array[Byte], MessageSummaryDto) =
    (
      msg.toString.getBytes,
      summary.copy(reason = MalformedPayload.label),
    )

  private def brokenSchemaVersion(
      msg: MessageDto,
      summary: MessageSummaryDto,
  ): (Array[Byte], MessageSummaryDto) =
    val field = "schema_version"

    choice(
      (
        toJson(msg.copy(schema_version = -1)),
        summary.copy(reason = UnsupportedSchemaVersion.label),
      ),
      (
        toJsonWithNullField(msg, field),
        summary.copy(reason = NotSetSchemaVersion.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(reason = MissingSchemaVersion.label),
      ),
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(reason = WrongTypeSchemaVersion.label),
      ),
    )

  private def brokenDeviceId(msg: MessageDto, summary: MessageSummaryDto): (Array[Byte], MessageSummaryDto) =
    val field = "device_id"

    choice(
      (
        toJsonWithNumField(msg, field),
        summary.copy(device_id = null, reason = WrongTypeDeviceId.label),
      ),
      (
        toJsonWithNullField(msg, field),
        summary.copy(device_id = null, reason = NotSetDeviceId.label),
      ),
      (
        toJson(msg.copy(device_id = "    ")),
        summary.copy(device_id = null, reason = NotSetDeviceId.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(device_id = null, reason = MissingDeviceId.label),
      ),
      (toJson(msg.copy(device_id = "potato")), summary.copy(reason = UnknownDeviceId.label)),
    )
  private def brokenSeq(msg: MessageDto, summary: MessageSummaryDto): (Array[Byte], MessageSummaryDto) =
    val field = "seq"

    choice(
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(seq = null, reason = WrongTypeSequence.label),
      ),
      (
        toJsonWithNullField(msg, field),
        summary.copy(seq = null, reason = NotSetSequence.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(seq = null, reason = MissingSequence.label),
      ),
      (toJson(msg.copy(seq = -1)), summary.copy(seq = "-1", reason = OutOfRangeSequence.label)),
    )

  private def brokenTs(
      msg: MessageDto,
      summary: MessageSummaryDto,
      now: Instant,
      tz: ZoneId,
  ): (Array[Byte], MessageSummaryDto) =
    val field = "ts"
    val localDateTime = LocalDateTime.ofInstant(now, tz)
    val futureTs =
      DateTimeFormatter.ofPattern(TsFormat).format(ZonedDateTime.ofInstant(now, tz).plus(1, ChronoUnit.YEARS))
    val noOffsetTs = DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(LocalDateTime.now)
    val localTime = DateTimeFormatter.ISO_TIME.format(localDateTime)

    choice(
      (
        toJsonWithoutField(msg, field),
        summary.copy(ts = null, expected_ts = null, reason = MissingTimestamp.label),
      ),
      (
        toJsonWithBooleanField(msg, field),
        summary.copy(ts = null, expected_ts = null, reason = WrongTypeTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = null)),
        summary.copy(ts = null, expected_ts = null, reason = NotSetTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = "   ")),
        summary.copy(ts = null, expected_ts = null, reason = NotSetTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = "gibberish")),
        summary.copy(ts = "gibberish", expected_ts = null, reason = UnparseableTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = DateTimeFormatter.ISO_DATE.format(localDateTime))),
        summary.copy(
          ts = DateTimeFormatter.ISO_DATE.format(localDateTime),
          expected_ts = null,
          reason = UnparseableTimestamp.label,
        ),
      ),
      (
        toJson(msg.copy(ts = localTime)),
        summary.copy(
          ts = localTime,
          expected_ts = null,
          reason = UnparseableTimestamp.label,
        ),
      ),
      (
        toJson(msg.copy(ts = "1")),
        summary.copy(ts = "1", expected_ts = null, reason = OutOfRangeTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = futureTs)),
        summary.copy(ts = futureTs, expected_ts = null, reason = OutOfRangeTimestamp.label),
      ),
      (
        toJson(msg.copy(ts = noOffsetTs)),
        summary.copy(ts = noOffsetTs, expected_ts = null, reason = UnparseableTimestamp.label),
      ),
    )

  private def multipleBrokens(
      msg: MessageDto,
      summary: MessageSummaryDto,
      device: Device,
  ): (Array[Byte], MessageSummaryDto) =
    choice(
      (
        toJson(msg.copy(schema_version = -1, ts = "potato")),
        summary.copy(reason = UnsupportedSchemaVersion.label),
      ),
      (
        toJsonWithoutField(msg.copy(ts = "potato"), "seq"),
        summary.copy(ts = "potato", expected_ts = null, reason = MissingSequence.label),
      ),
      (
        toJsonWithoutField(msg.copy(measurement = invalidMeasurement(device.dType)), "ts"),
        summary.copy(ts = null, expected_ts = null, reason = MissingTimestamp.label),
      ),
      (
        toJson(msg.copy(device_id = "=^.^=", measurement = invalidMeasurement(device.dType))),
        summary.copy(device_id = "=^.^=", ts = "hello", expected_ts = null, reason = UnknownDeviceId.label),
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
          reason = UnsupportedSchemaVersion.label,
        ),
      ),
    )

  private def brokenMeasurement(
      msg: MessageDto,
      summary: MessageSummaryDto,
      deviceType: DeviceType,
  ): (Array[Byte], MessageSummaryDto) =
    val field = "measurement"

    choice(
      (
        toJsonWithPotatoField(msg, field),
        summary.copy(reason = WrongTypeMeasurement.label),
      ),
      (
        toJsonWithoutField(msg, field),
        summary.copy(reason = MissingMeasurement.label),
      ),
      (
        toJsonWithNullField(msg, field),
        summary.copy(reason = NotSetMeasurement.label),
      ),
      (
        toJson(msg.copy(measurement = invalidMeasurement(deviceType))),
        summary.copy(reason = OutOfRangeMeasurement.label),
      ),
    )

  private def choice(options: (Array[Byte], MessageSummaryDto)*) =
    options(Random.nextInt(options.length))

  private def toJson(msg: MessageDto): Array[Byte] = write(msg).getBytes(UTF_8)

  private def toJsonWithoutField(msg: MessageDto, field: String): Array[Byte] =
    val jsonMsg = writeJs(msg)
    jsonMsg.obj.remove(field)
    ujson.write(jsonMsg).getBytes(UTF_8)

  private def toJsonWithPotatoField(msg: MessageDto, field: String): Array[Byte] =
    val jsonMsg = writeJs(msg)
    jsonMsg.obj(field) = ujson.Str("potato")
    ujson.write(jsonMsg).getBytes(UTF_8)

  private def toJsonWithNullField(msg: MessageDto, field: String): Array[Byte] =
    val jsonMsg = writeJs(msg)
    jsonMsg.obj(field) = ujson.Null
    ujson.write(jsonMsg).getBytes(UTF_8)

  private def toJsonWithNumField(msg: MessageDto, field: String): Array[Byte] =
    val jsonMsg = writeJs(msg)
    jsonMsg.obj(field) = ujson.Num(5)
    ujson.write(jsonMsg).getBytes(UTF_8)

  private def toJsonWithBooleanField(msg: MessageDto, field: String): Array[Byte] =
    val jsonMsg = writeJs(msg)
    jsonMsg.obj(field) = ujson.Bool(true)
    ujson.write(jsonMsg).getBytes(UTF_8)

  private def validTimestamp(now: Instant, tz: ZoneId): String =
    Random.nextInt(3) match
      case 0 => now.toString
      case 1 => now.getEpochSecond.toString
      case 2 => DateTimeFormatter.ofPattern(TsFormat).format(now.atZone(tz))

  private def validMeasurement(deviceType: DeviceType): Float =
    Random.between(deviceType.interval.minInc, deviceType.interval.maxInc)

  private def invalidMeasurement(deviceType: DeviceType): Float =
    if Random.nextBoolean() then Random.between(Float.MinValue, deviceType.interval.minInc)
    else Random.between(Math.nextUp(deviceType.interval.maxInc), Float.MaxValue)
