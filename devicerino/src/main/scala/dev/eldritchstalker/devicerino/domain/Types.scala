package dev.eldritchstalker.devicerino.domain

opaque type DeviceId = String

object DeviceId:

  def from(s: String): Either[String, DeviceId] =
    Either.cond(!s.isBlank, s, "DeviceId cannot be empty")

  extension (di: DeviceId) def value: String = di

opaque type Latitude = Double

object Latitude:

  def from(d: Double): Either[String, Latitude] =
    Either.cond(d >= -90 && d <= 90, d, s"Latitude $d must be in the interval [-90, 90]")

  extension (l: Latitude) def value: Double = l

opaque type Longitude = Double

object Longitude:

  def from(d: Double): Either[String, Longitude] =
    Either.cond(d >= -180 && d <= 180, d, s"Longitude $d must be in the interval [-180, 180]")

  extension (l: Longitude) def value: Double = l
