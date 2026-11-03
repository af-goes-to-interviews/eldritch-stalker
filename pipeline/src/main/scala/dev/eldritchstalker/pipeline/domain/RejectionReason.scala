package dev.eldritchstalker.pipeline.domain

trait RejectionReason:
  val label: String = toUpperSnake(this.toString)
  private def toUpperSnake(s: String): String =
    s.flatMap {
      case c if c.isUpper => s"_$c"
      case c              => c.toString
    }.stripPrefix("_")
      .toUpperCase

enum StructuralRejectionReason extends RejectionReason:
  case MalformedPayload
  case MissingSchemaVersion
  case WrongTypeSchemaVersion
  case NotSetSchemaVersion
  case MissingDeviceId
  case WrongTypeDeviceId
  case NotSetDeviceId
  case WrongTypeSequence
  case MissingSequence
  case NotSetSequence
  case MissingTimestamp
  case WrongTypeTimestamp
  case NotSetTimestamp
  case WrongTypeMeasurement
  case MissingMeasurement
  case NotSetMeasurement

enum RealityCheckRejectionReason extends RejectionReason:
  case UnsupportedSchemaVersion

enum DomainRejectionReason extends RejectionReason:
  case SequenceConflict
  case UnknownDeviceId
  case OutOfRangeSequence
  case UnparseableTimestamp
  case OutOfRangeTimestamp
  case NoOffsetTimestamp
  case OutOfRangeMeasurement
