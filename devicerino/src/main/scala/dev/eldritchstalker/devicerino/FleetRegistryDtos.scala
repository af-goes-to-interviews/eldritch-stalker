package dev.eldritchstalker.devicerino

import upickle.ReadWriter

case class DeviceDto(device_id: String, longitude: Double, latitude: Double, tz: String) derives ReadWriter

case class FleetRegistryDto(devices: Map[String, List[DeviceDto]]) derives ReadWriter
