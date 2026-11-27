# Entropynator

## What's this?

A lightweight test-data generator that publishes valid and broken messages to an MQTT broker.

## What can it do?

Loads a configuration file with information about the devices that are part of the IoT fleet, from the path specified by the `entropynator.fleet.registry` system property. Based on this device configuration, it generates messages on their behalf and publishes them to their specific MQTT topics, at their configured intervals (see [devicerino's README](../devicerino/README.md) for more details). It works continuously until terminated.

### Broken messages

A system property named `entropynator.chaos.percentage` controls the percentage of broken messages (must be set in the interval [1, 100]) that will be generated. It can be adjusted from the file `docker-compose.yml`.

A broken message can be obtained in various ways:
* NULL/empty values
* missing mandatory fields
* values of a wrong data type (e.g. a boolean instead of an integer)
* out of range values 

Each broken message has a rejection reason attached, which will be published in a [summary](#summary-file) created when the application exits.

#### Rejection reasons

Common rejection reasons:

|field | data type | missing RR| null/blank RR| wrong type RR| 
|---|---|---|---|---|
|schema_version|int|MISSING_SCHEMA_VERSION|NOT_SET_SCHEMA_VERSION|WRONG_TYPE_SCHEMA_VERSION|
|seq|long|MISSING_SEQUENCE|NOT_SET_SEQUENCE|WRONG_TYPE_SEQUENCE|
|device_id|string|MISSING_DEVICE_ID|NOT_SET_DEVICE_ID|WRONG_TYPE_DEVICE_ID|
|ts|string or long|MISSING_TIMESTAMP|NOT_SET_TIMESTAMP|WRONG_TYPE_TIMESTAMP|
|measurement|float|MISSING_MEASUREMENT|NOT_SET_MEASUREMENT|WRONG_TYPE_MEASUREMENT|

Specific rejection reasons:
* `MALFORMED_PAYLOAD`: the message can't be parsed as valid JSON
* `UNSUPPORTED_SCHEMA_VERSION`: pipeline doesn't recognise the schema version
* `UNKNOWN_DEVICE_ID`: the device ID is not present in the fleet registry configuration file
* `OUT_OF_RANGE_SEQUENCE`: less than 1
* `OUT_OF_RANGE_TIMESTAMP`: older than 5 years, newer than a year (considering the current time)
* `OUT_OF_RANGE_MEASUREMENT`: outside the valid measurement range, as defined in the devicerino project (check its [README](../devicerino/README.md))

### Summary file

A summary file of all the messages that have been published in that session, along with their expected validation outcomes, is written in the directory pointed by the `entropynator.homeDir` system variable. The summary file name follows the pattern `summary_(count of how many messages got published)_(timestamp in milliseconds).json`.

It includes the fields:
* device_id
* ts
* expected_ts (NULL if it can't be parsed successfully)
* seq
* outcome (ACCEPTED/REJECTED)
* reason (omitted if the message is meant to be ACCEPTED)

Example of a summary file's contents: 
```json
[
  {"device_id":"device-t01a3","seq":"1","ts":"1795625242","expected_ts":"2026-11-25T16:47:22Z","outcome":"ACCEPTED"},
  {"device_id":"device-t02b7","seq":"1","ts":"2026-11-25T11:47:22-05:00","expected_ts":"2026-11-25T16:47:22Z","outcome":"ACCEPTED"},
  {"device_id":"device-s01a6","seq":"1","ts":"2026-11-25T16:47:31Z","expected_ts":"2026-11-25T16:47:31Z","outcome":"REJECTED","reason":"NOT_SET_SCHEMA_VERSION"}
]
```
### Known limitations

The sequence number for each device starts from 1 every time Entropynator is started, so the databases should be purged before starting a new session to avoid conflicts with previously ingested messages.

## See it run

The whole system must be set up first, by following the instructions from [the root README's "See it run" section](../README.md#see-it-run).
Then run `docker compose up entropynator`.

Remember to update `entropynator.chaos.percentage` in `docker-compose.yml` beforehand, to suit your needs (the default value is 13).