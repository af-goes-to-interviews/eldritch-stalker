package dev.eldritchstalker.devicerino.domain

import scala.concurrent.duration.*

case class Publish(topic: String, interval: FiniteDuration)
case class Interval(minInc: Float, maxInc: Float)

enum DeviceType(val publish: Publish, val interval: Interval):
  case Temperature extends DeviceType(Publish("sensors/temp", 60.seconds), Interval(-40, 85))
  case GeigerCounter extends DeviceType(Publish("sensors/geiger", 80.seconds), Interval(0.02, 5))
  case ElectromagneticField extends DeviceType(Publish("sensors/emf", 75.seconds), Interval(0.01, 100))
  case Sound extends DeviceType(Publish("sensors/sound", 30.seconds), Interval(20, 120))
  case Ion extends DeviceType(Publish("sensors/ion", 90.seconds), Interval(10, 2_000_000))

  def upperQuartile: Double = interval.maxInc - .25 * (interval.maxInc - interval.minInc)
