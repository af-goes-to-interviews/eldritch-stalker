## entropynator

Lightweight test-data generator the publishes valid and broken messages to an MQTT broker

--------------

system properties: 
-Dentropynator.env=a/b/.env
-Dentropynator.certs=c/d/ca.crt
-Dentropynator.fleet.registry=config/iot-devices-fleet.json
-Dentropynator.homeDir= -->logs will be here (in logs dir) + summary json will be written here summary_ts.json
-Dentropynator.chaos.percentage=[1,100]

###  known limitations/constraints:
- validation of iot-devices-fleet.json: duplicate device IDs can mask other problems and vice-versa
- messages are valid UTF-8 JSON 

### fleet config
type, device ID, coords, IANA zone
+ example 


### ts field
- all device types have the timestamp field named the same, "ts"
- valid:
    - string, instant with offset/Z - strict RFC 3339 (iso 8601)
    - string, utc instant (unix timestamp in seconds)
    - numeric, utc instant (unix timestamp in seconds)
- invalid: 
    - string, local datetime (no offset/Z) - can't know if it's utc or local time and won't gamble it
    - string, date time with Z - in the far future
    - string, date time with Z - in the far past
    - string, date time with Z - incorrect format
    - string, local date
    - string, local time
    - feb 30
    - empty
    - null
    - wrong type 
    - missing
    - numeric: 0, -5, number bigger than now (window of 5 years, past|future)

pipeline @silver level:
- string - instant with offset/z -> accepted
- numeric - considered utc instant (unix timestamp) -> accepted if it's within a reasonable interval of 10 years let's say
- string - local datetime, date, time -> rejected (dlq)
- window of valid timestamps: [10 years ago, 5 minutes in the future]; now = ingestion timestamp of the message

! store these @silver
- event time utc (instant)
- tz

### invalid fields:
- for all: missing, empty, null, wrong type
1) schema_version
2) device_id
3) seq
4) ts 
5) measurement

! order of validation:
malformed payload
schema version
device ID
seq 
ts
measurement
seq conflict - dropped

! general order:
malformed payload
missing field
null value
wrong data type


|field | data types | missing | null | wrong type|
|---|---|---|---|---|
|schema_version|int|SCHEMA_VERSION_MISSING|SCHEMA_VERSION_NOT_SET|SCHEMA_VERSION_WRONG_TYPE|
|seq|long|SEQ_MISSING|SEQ_NOT_SET|SEQ_WRONG_TYPE|
|device_id|str|DEVICE_ID_MISSING|DEVICE_ID_NOT_SET|DEVICE_ID_WRONG_TYPE|
|ts| str or long|TS_MISSING|TS_NOT_SET|TS_WRONG_TYPE|
|measurement|float|MEASUREMENT_MISSING|MEASUREMENT_NOT_SET|MEASUREMENT_WRONG_TYPE|


! store rejection reason @dlq
Rejection reasons:
SEQ_CONFLICT --> same (deviceId, seq) but different payload
MALFORMED_PAYLOAD
SCHEMA_VERSION_UNSUPPORTED
SCHEMA_VERSION_MISSING
SCHEMA_VERSION_WRONG_TYPE
DEVICE_ID_WRONG_TYPE
DEVICE_ID_MISSING
DEVICE_ID_UNKNOWN
SEQ_WRONG_TYPE
SEQ_MISSING
SEQ_OUT_OF_RANGE
TS_MISSING
TS_UNPARSEABLE
TS_OUT_OF_RANGE
TS_NO_OFFSET
MEASUREMENT_WRONG_TYPE
MEASUREMENT_MISSING
MEASUREMENT_OUT_OF_RANGE

### message
* fields:
    - schema_version: 1
    - device_id: string
    - seq: long, scoped per device
    - ts
    - measurement: long

!  schema version 1 - expected fields    

### device type - unit of measurement contracts: 
temperature -> celsius degree
geiger counter -> µSv/h (micro sieverts per hour)
emf -> µT (micro tesla)
sound -> dB
ion -> ions/cm^3
 