package dev.eldritchstalker.entropynator.domain

import scala.concurrent.duration.*

enum DeviceType(val publishTopic: String, val publishInterval: FiniteDuration):
  case Temperature extends DeviceType("sensors/temp", 60.seconds)
  case GeigerCounter extends DeviceType("sensors/geiger", 80.seconds)
  case ElectromagneticField extends DeviceType("sensors/emf", 75.seconds)
  case Sound extends DeviceType("sensors/sound", 30.seconds)
  case Ion extends DeviceType("sensors/ion", 90.seconds)
