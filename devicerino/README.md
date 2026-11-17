# devicerino

loads iot-devices-fleet.config
prints its SHA-256
validates and parses the content

entrypoint: FleetRegistryOps.load(Path)
returns: FleetRegistry, with methods:
- findById
- findByType

validations: 
file not empty
device IDs unique (even across category)
device type is one of these (case-sensitive): 
Temperature
GeigerCounter
ElectromagneticField
Sound
Ion

also holds domain types about device stuff