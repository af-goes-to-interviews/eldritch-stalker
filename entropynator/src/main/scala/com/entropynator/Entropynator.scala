package com.entropynator

import com.entropynator.config.IotFleetRegistry

@main
def main(): Unit =
  IotFleetRegistry.fleet match
    case Left(problem)  => println(s"PROBLEM!! $problem")
    case Right(devices) => println(s"Found ${devices.size} devices")

//  Publisher.publish("Hello from Scala!", "test/scala")
