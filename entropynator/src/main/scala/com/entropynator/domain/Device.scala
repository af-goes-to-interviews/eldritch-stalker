package com.entropynator.domain

import com.entropynator.domain.DeviceId
import com.entropynator.domain.Latitude
import com.entropynator.domain.Longitude

import java.time.ZoneId

case class Device(dType: DeviceType, id: DeviceId, lat: Latitude, long: Longitude, tz: ZoneId)
