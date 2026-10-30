package dev.eldritchstalker.entropynator.config

import dev.eldritchstalker.entropynator.domain.DeviceId

sealed trait ValidationFailure:
  def msg: String

case class DeviceValidationFailure(deviceType: String, index: Int, reason: String) extends ValidationFailure:
  def msg: String = s"$deviceType device is misconfigured (entry ${index + 1}) because: $reason"

case class DeviceIdDuplicationFailure(deviceId: DeviceId, times: Int) extends ValidationFailure:
  def msg: String = s"Device $deviceId appears $times times"
