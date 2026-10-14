package com.entropynator.domain

import com.entropynator.domain.DeviceId
import com.entropynator.domain.Latitude
import com.entropynator.domain.Longitude

case class Device(dType: DeviceType, id: DeviceId, lat: Latitude, long: Longitude, tz: String)
