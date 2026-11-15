package dev.eldritchstalker.pipeline.bronze.kit
import dev.eldritchstalker.pipeline.bronze.kit.CauseOfDemise

enum CauseOfDemise(val label: String):
  case IdleExceeded extends CauseOfDemise("idle_exceeded")
  case TotalDurationExceeded extends CauseOfDemise("total_duration_exceeded")
  case LostMqttConn(cause: Throwable) extends CauseOfDemise("lost_mqtt_conn")
  case CouldNotInsert(cause: Throwable) extends CauseOfDemise("could_not_insert")

  def causeMessage: String = this.match
    case LostMqttConn(t)   => t.getMessage
    case CouldNotInsert(t) => t.getMessage
    case _                 => ""

case class RunSummary(batchId: Long, countMsgsReceived: Long, countMsgsInserted: Long, causeOfDemise: CauseOfDemise)
