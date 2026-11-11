package dev.eldritchstalker.devicerino.domain

import java.time.ZoneId

case class Device(dType: DeviceType, id: DeviceId, lat: Latitude, long: Longitude, tz: ZoneId)

case class DeviceRow(deviceType: String, id: String, latitude: Double, longitude: Double, tz: String)

object DeviceRow:
  def from(d: Device ) : DeviceRow =
    DeviceRow(d.dType.toString, d.id.value, d.lat.value, d.long.value, d.tz.getId)
