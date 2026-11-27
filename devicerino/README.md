# Devicerino

## What's this?

A small shared project that holds the IoT device domain model and fleet configuration loading functionality.

### IoT device, what's that?

In this context, a device is defined by:
* type (see [available types](#device-type-definitions))
* unique identifier within the fleet (yes, even across types)
* timezone 
* latitude and longitude - geographical coordinates of where it's placed

## What can it do?

### Device type definitions 

It currently holds the configuration of five device types that measure the following:
* temperature (degrees Celsius)
* radiation (µSv/h) 
* electromagnetic field strength (µT)
* sound level (dB)
* ion concentration (ions/cm^3)

Each device type configuration specifies:
* valid measurement range
* suspicious measurement range (upper quartile of the entire valid range)
* measurement publishing interval
* the MQTT topic to which measurements are published

Valid measurement ranges:
|Device type|Interval|
|--|--|
|Temperature|[-40, 85]|
|GeigerCounter|[0.02, 5]|
|ElecromagneticField|[0.01, 100]|
|Sound|[20, 120]|
|Ion|[10, 2_000_000]|

### Loading of device configuration

The entrypoint is:
```scala
FleetRegistryOps.load(Path)
```
It loads the JSON file indicated by the given `Path`, calculates and prints its SHA-256 checksum, validates its content, and returns an `Either[FleetRegistryTrouble, FleetRegistry]`.

The resulting `FleetRegistry` provides these operations: 
```scala
findByType(x: DeviceType)
findById(x: String)
toRows: List[DeviceRow] // useful for Spark data frames
all: List[Device]
```
Loading failures are communicated through `FleetRegistryTrouble`, which provides a description through its `message` field.

The validations that are applied are:
* path exists and is accessible
* file is not empty
* file contains valid JSON
* mandatory fields are present (`device_id`, `latitude`, `longitude`, `tz`)
* device IDs are unique across the entire fleet
* device types are valid and case-sensitive (`Temperature`, `GeigerCounter`, `ElectromagneticField`, `Sound`, `Ion`)

Example of valid `iot-devices-fleet.json`:
```json
{
  "devices": {
    "Temperature": [
      {"device_id": "device-t01a3", "longitude": -73.9822, "latitude": 40.7532, "tz": "America/New_York"},
      {"device_id": "device-t02b7", "longitude": -73.9855, "latitude": 40.7580, "tz": "America/New_York"},
      {"device_id": "device-t03c9", "longitude": -73.9654, "latitude": 40.7829, "tz": "America/New_York"}
    ],
    "GeigerCounter": [
      {"device_id": "device-g01m4", "longitude": -73.9822, "latitude": 40.7535, "tz": "America/New_York"},
      {"device_id": "device-g02n8", "longitude": -73.9850, "latitude": 40.7575, "tz": "America/New_York"}
    ],
    "ElectromagneticField": [
      {"device_id": "device-e01d3", "longitude": -73.9830, "latitude": 40.7528, "tz": "America/New_York"}
    ],
    "Sound": [
      {"device_id": "device-s01a6", "longitude": -73.9815, "latitude": 40.7538, "tz": "America/New_York"},
      {"device_id": "device-s02b2", "longitude": -73.9848, "latitude": 40.7578, "tz": "America/New_York"},
      {"device_id": "device-s03c8", "longitude": -73.9658, "latitude": 40.7832, "tz": "America/New_York"}
    ],
    "Ion": [
      {"device_id": "device-i01f3", "longitude": -73.9828, "latitude": 40.7530, "tz": "America/New_York"}
    ]
  }
}
```