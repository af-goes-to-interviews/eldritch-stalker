package dev.eldritchstalker.entropynator.domain

import java.time.ZoneId

case class Device(dType: DeviceType, id: DeviceId, lat: Latitude, long: Longitude, tz: ZoneId)
