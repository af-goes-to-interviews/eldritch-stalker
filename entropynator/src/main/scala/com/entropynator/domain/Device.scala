package com.entropynator.domain

import com.entropynator.domain.DeviceId
import com.entropynator.domain.Latitude
import com.entropynator.domain.Longitude

case class Device(deviceType: DeviceType, deviceId: DeviceId, lat: Latitude, long: Longitude)
