package com.entropynator

import com.entropynator.config.FleetRegistry
import com.typesafe.scalalogging.LazyLogging

object Entropynator extends LazyLogging:
  @main
  def main(): Unit =
    FleetRegistry.fleet match
      case Left(problem)  => logger.error(s"PROBLEM!! $problem")
      case Right(devices) => logger.info(s"Found ${devices.size} devices")

//  Publisher.publish("Hello from Scala!", "test/scala")
