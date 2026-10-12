package com.entropynator.config

import upickle.ReadWriter

case class DeviceJsonModel(device_id: String, longitude: Double, latitude: Double) derives ReadWriter

case class FleetRegistryJsonModel(devices: Map[String, List[DeviceJsonModel]]) derives ReadWriter
