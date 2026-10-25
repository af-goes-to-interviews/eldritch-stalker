package dev.eldritchstalker.entropynator.domain

enum Outcome(val label: String):
  case Accepted extends Outcome("ACCEPTED")
  case Rejected extends Outcome("REJECTED")

enum RejectionReason(val label: String):
  case MalformedPayload extends RejectionReason("MALFORMED_PAYLOAD")
  case SequenceConflict extends RejectionReason("SEQ_CONFLICT")
  case UnsupportedSchemaVersion extends RejectionReason("SCHEMA_VERSION_UNSUPPORTED")
  case MissingSchemaVersion extends RejectionReason("SCHEMA_VERSION_MISSING")
  case WrongTypeSchemaVersion extends RejectionReason("SCHEMA_VERSION_WRONG_TYPE")
  case UnknownDeviceId extends RejectionReason("DEVICE_ID_UNKNOWN")
  case MissingDeviceId extends RejectionReason("DEVICE_ID_MISSING")
  case WrongTypeDeviceId extends RejectionReason("DEVICE_ID_WRONG_TYPE")
  case WrongTypeSequence extends RejectionReason("SEQ_WRONG_TYPE")
  case MissingSequence extends RejectionReason("SEQ_MISSING")
  case OutOfRangeSequence extends RejectionReason("SEQ_OUT_OF_RANGE")
  case MissingTimestamp extends RejectionReason("TS_MISSING")
  case UnparseableTimestamp extends RejectionReason("TS_UNPARSEABLE")
  case OutOfRangeTimestamp extends RejectionReason("TS_OUT_OF_RANGE")
  case NoOffsetTimestamp extends RejectionReason("TS_NO_OFFSET")
  case WrongTypeMeasurement extends RejectionReason("MEASUREMENT_WRONG_TYPE")
  case MissingMeasurement extends RejectionReason("MEASUREMENT_MISSING")
  case OutOfRangeMeasurement extends RejectionReason("MEASUREMENT_OUT_OF_RANGE")
