package dev.eldritchstalker.pipeline.silver

import com.fasterxml.jackson.core.JacksonException
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.domain.RealityCheckRejectionReason.UnsupportedSchemaVersion
import dev.eldritchstalker.pipeline.domain.RejectionReason
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MalformedPayload
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MissingDeviceId
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MissingMeasurement
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MissingSchemaVersion
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MissingSequence
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.MissingTimestamp
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.NotSetDeviceId
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.NotSetMeasurement
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.NotSetSchemaVersion
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.NotSetSequence
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.NotSetTimestamp
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeDeviceId
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeMeasurement
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeSchemaVersion
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeSequence
import dev.eldritchstalker.pipeline.domain.StructuralRejectionReason.WrongTypeTimestamp

object PayloadValidator extends LazyLogging:
  private val schemaVersionSpec = FieldSpec(
    "schema_version",
    RejectionReasonsBundle(MissingSchemaVersion, NotSetSchemaVersion, WrongTypeSchemaVersion),
    (n: JsonNode) => n.isIntegralNumber && n.canConvertToInt,
  )

  // TODO: keep this for structural integrity, have a new one for domain integrity - think of better names!

  private val structuralChecks = Map(
    1 -> List(
      FieldSpec(
        "device_id",
        RejectionReasonsBundle(MissingDeviceId, NotSetDeviceId, WrongTypeDeviceId),
        (n: JsonNode) => n.isTextual,
      ),
      FieldSpec(
        "seq",
        RejectionReasonsBundle(MissingSequence, NotSetSequence, WrongTypeSequence),
        (n: JsonNode) => n.isIntegralNumber && n.canConvertToLong,
      ),
      FieldSpec(
        "ts",
        RejectionReasonsBundle(MissingTimestamp, NotSetTimestamp, WrongTypeTimestamp),
        (n: JsonNode) => n.isIntegralNumber && n.canConvertToLong || n.isTextual,
      ),
      FieldSpec(
        "measurement",
        RejectionReasonsBundle(MissingMeasurement, NotSetMeasurement, WrongTypeMeasurement),
        (n: JsonNode) => n.isNumber,
      ),
    ),
  )
  private val domainChecks = Map(1 -> List())
  private val objectMapper = ObjectMapper().configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true)

  private case class RejectionReasonsBundle(
      missing: StructuralRejectionReason,
      notSet: StructuralRejectionReason,
      wrongType: StructuralRejectionReason,
  )

  private case class FieldSpec(name: String, rejectionReasons: RejectionReasonsBundle, typeCheck: JsonNode => Boolean)

  def run(payload: String): Option[RejectionReason] =
    if payload == null then Some(MalformedPayload)
    else
      try
        val root = objectMapper.readTree(payload)

        Option.when(!root.isObject)(MalformedPayload).orElse

        if !root.isObject then Some(MalformedPayload)
        else
          checkStructure(schemaVersionSpec, root) match
            case Some(rejectionReason) => Some(rejectionReason)
            case None                  =>
              structuralChecks.get(root.get("schema_version").asInt()) match
                case None        => Some(UnsupportedSchemaVersion)
                case Some(specs) => specs.iterator.flatMap(spec => checkStructure(spec, root)).nextOption()
      catch
        case e: JacksonException =>
          logger.error(s"Trouble validating payload $payload", e)
          Some(MalformedPayload)

  private def checkStructure(spec: FieldSpec, tree: JsonNode): Option[StructuralRejectionReason] =
    if !tree.has(spec.name) then Some(spec.rejectionReasons.missing)
    else
      val node = tree.get(spec.name)
      if node.isNull then Some(spec.rejectionReasons.notSet)
      else if !spec.typeCheck(node) then Some(spec.rejectionReasons.wrongType)
      else if node.isTextual && node.asText.isBlank then Some(spec.rejectionReasons.notSet)
      else None
