# Eldritch Stalker

Micro-batch IoT data pipeline orchestrated with Apache Airflow, built with Scala 3 and Apache Spark

![Data Engineering](https://img.shields.io/badge/Data_Engineering-Pipeline-0A66C2?style=flat)
![Portfolio](https://img.shields.io/badge/Portfolio-Project%202/3-green?style=flat)
[![Maintenance](https://img.shields.io/badge/Maintained-Yes-green.svg)](https://github.com/af-goes-to-interviews/eldritch-stalker)

![Scala](https://img.shields.io/badge/Scala-3-DC322F?style=flat&logo=scala&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=flat&logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?style=flat&logo=mongodb&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
![Linux](https://img.shields.io/badge/Linux-FCC624?style=flat&logo=linux&logoColor=black)

![GitHub last commit](https://img.shields.io/github/last-commit/af-goes-to-interviews/eldritch-stalker?style=flat)


## What's this?

### Story time

We've been tasked by Dr. Venkman from the Ghostbusters team to help them track hauntings!

They scattered a bunch of IoT devices across New York, hoping to track ghosts' movements and lairs through suspicious
readings and good luck.

### What it does

It processes the measurements these devices send to identify anomalies, detect potential hauntings, and locate haunting
hotspots. Everything is tied to the geographical coordinates of where the devices were deployed.

## How it works

### High-level architecture

#### Data generation

The [Entropynator](entropynator/README.md) project simulates the IoT fleet, publishing messages to Mosquitto, an MQTT
broker.

#### Orchestration and processing

Airflow orchestrates the pipeline, triggering a new run every 3 minutes. Each run performs the following tasks in order:

1) generate a unique batch_id (uses a PostgreSQL sequence), which is passed to all the following tasks
2) ingest messages
    * subscribes to the "sensors/#" topics
    * receives messages from the Mosquitto broker
    * for each message inserts into the `bronze.raw_messages` MongoDB collection
    * writes an audit record to the `audit.ingestion_audit` MongoDB collection
3) transform the batch
    * loads the batch from the `bronze.raw_messages` MongoDB collection
    * validates the structural and domain constraints, applies intra-batch deduplication
    * saves the valid cleaned messages into `silver.staging_measurements` PostgreSQL table, then merges them into
      `silver.measurements` and `silver.devices`, to avoid any inter-batch duplicates
    * writes the rejected messages and their reasons to the `dlq.rejected` MongoDB collection
    * writes an audit record to the `audit.transformation_audit` MongoDB collection
4) refresh the gold layer
    * execute the PostgreSQL function `gold.refresh_anomaly_episodes`, which updates the `gold.anomaly_episodes` table.
      The analytical views `gold.hauntings` and `gold.hotspots` build on this table.

You can read more about the ingest and transform steps in the [pipeline's README](pipeline/README.md).

#### Storage

The pipeline follows the Medallion Architecture, organising data into three layers: bronze, silver, and gold.

1) MongoDB
    * `bronze` db with the `raw_messages` collection - bronze layer, storing raw ingested messages
    * `dlq` db with the `rejected` collection - holds references to rejected messages and their rejection reasons
    * `audit` db with the `ingestion_audit` and `transformation_audit` collections - store basic ingestion and
      transformation statistics
2) PostgreSQL with PostGIS extension
    * `silver` schema with:
        * `staging_measurements`: temporary staging area for validated measurements
        * `measurements`: fact table with device measurements
        * `devices`: device dimension
    * `gold` schema with:
        * `anomaly_episodes`: detected anomaly episodes
        * `gold.hauntings` and `gold.hotspots`: analytical views using spatial queries and aggregations
        * `gold.data_freshness` and `gold.device_monthly_summary`: operational and analytical reporting views

```mermaid
---
title: Quick view of the data flow through the pipeline
config:
    theme: basic
---
flowchart TD
    A[Entropynator] -->|publish| B[Mosquitto]
    B -->|subscribe| C[Ingest]
    C -->|insert| D[(MongoDB: Bronze)]
    C -->|audit| E[(MongoDB: Audit)]
    D -->|load batch| F[Transform]
    F -->|valid measurements| G[(PostgreSQL: Silver)]
    F -->|rejected messages| H[(MongoDB: DLQ)]
    F -->|audit| E
    G -->|refresh anomaly episodes| I[gold.anomaly_episodes]
    I --> J[Analytical views]
```

#### Idempotency

The pipeline is designed to tolerate task retries and at-least-once message delivery.

The Airflow DAG is configured to retry tasks twice, offering the tasks the same `batch_id`.

Considerations:

* ingest: the same MQTT message can be inserted multiple times into the `bronze` layer. Mosquitto is
  configured with `QoS=1`, which provides "at-least-once" delivery, which implies "sometimes more
  than once".
* transform: intra-batch deduplication is always applied. Validated messages are first inserted into a staging table,
  then merged into
  the silver fact and dimension tables; helps avoid inter-batch duplicates.
* gold layer: everything here depends on `gold.anomaly_episodes` whose refresh is triggered by a PostgreSQL function
  called as the final task in the Airflow DAG. The refresh does an upsert, so rerunning it can't create duplicates.

### Data contracts & governance

#### Upstream contracts

The JSON file `iot-devices-fleet.json` holds the configuration of the devices in the IoT fleet, on which both the
pipeline and Entropynator rely. When it's loaded, a SHA-256 checksum is printed for verification. The configuration is
validated, as
per [this section](devicerino/README.md#loading-of-device-configuration).

#### Downstream contracts

Data serving is done via the `gold` schema of the PostgreSQL database, through the following views:

* `gold.hauntings`: groups of at least two anomaly episodes from different device types in a 1 km radius, within a
  7-minute window (overlapping), based on the start of the anomaly episodes.

| Name           | Type                     | Comment                                                                          |
|----------------|--------------------------|----------------------------------------------------------------------------------|
| cluster_id     | text                     | Cluster ID. Never NULL.                                                          |
| devices        | text                     | Comma-separated list of unique device IDs involved, in sorted order. Never NULL. |
| aprox_ts_start | timestamp with time zone | Start timestamp of the oldest anomaly in the haunting. UTC. Never NULL.          |
| aprox_ts_end   | timestamp with time zone | End timestamp of the newest anomaly in the haunting. UTC. Never NULL.            |

* `gold.hotspots`: streaks of at least 10 hauntings in a 30-day interval, counted given the starting date of the first
  haunting. One row per combination of cluster ID and involved devices, only the most recent is considered.

| Name          | Type                     | Comment                                                                          |
|---------------|--------------------------|----------------------------------------------------------------------------------|
| cluster_id    | text                     | Cluster ID. Never NULL.                                                          |
| devices       | text                     | Comma-separated list of unique device IDs involved, in sorted order. Never NULL. |
| last_day      | timestamp with time zone | Last day of the 30-day interval. UTC. Never NULL.                                |
| cnt_hauntings | numeric                  | Number of involved hauntings. Never NULL.                                        |

* `gold.data_freshness`: one row per device in the system. Data freshness status and measurements count.

| Name               | Type   | Comment                                                                                                                                                                          |
|--------------------|--------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| device_id          | text   | Device ID. Never NULL.                                                                                                                                                           |
| device_type        | text   | Device type. Never NULL.                                                                                                                                                         |
| status             | text   | Based on the ingestion timestamp of the latest measurement of the given device. Can be NEVER_SEEN, STALE (no valid measurements within the last 15 minutes), ACTIVE. Never NULL. |
| count_measurements | bigint | Number of measurements for the given device. 0 if the device has none. Never NULL.                                                                                               |

* `gold.device_monthly_summary`: one row per device per calendar month, from the device's first valid measurement
  through the current (partial) month. Months without readings appear with zero counts. Months are based on
  ingestion_ts.

| Name           | Type    | Comment                                                                                               |
|----------------|---------|-------------------------------------------------------------------------------------------------------|
| device_id      | text    | Device ID. Never NULL.                                                                                |
| month          | text    | Calendar month as text, YYYY-MM. Never NULL.                                                          |
| prev_cnt_sus   | bigint  | cnt_sus of the previous month. NULL only in the device's first month.                                 |
| prev_cnt_total | bigint  | cnt_total of the previous month. NULL only in the device's first month.                               |
| prev_pct_sus   | numeric | pct_sus of the previous month. NULL in the first month, or when the previous month had zero readings. |
| cnt_sus        | bigint  | Number of readings flagged is_suspicious in the month. Never NULL; 0 if none.                         |
| cnt_total      | bigint  | Number of valid readings ingested in the month. Never NULL; 0 if none.                                |
| pct_sus        | numeric | cnt_sus / cnt_total * 100, 2 decimals. NULL when cnt_total = 0 (undefined, not 0%).                   |

NB: documentation for all PostgreSQL tables and views can be found [here](docs/pg), generated with `tbls`

#### Input retention

The `bronze` db is never purged, therefore everything successfully persisted is stored forever.

### Reliability & operations

#### Failure points

1) MQTT disconnect: if the MQTT connection is lost during ingestion, the task fails. It will be retried, if there are
   any retries left. Audit marks the termination reason `lost_mqtt_conn` and the exception message is stored as cause.
2) MongoDB insert failure:
    1) if inserting a message into `bronze.raw_messages` fails, the task fails. The audit record uses `could_not_insert`
       as a termination reason, and the exception message as cause.
    2) if persisting an audit record fails, the problem is logged, but the task does not fail.
3) PostgreSQL failures: these propagate and cause the corresponding task to fail
4) Spark failures: these also propagate and cause the corresponding task to fail
5) Airflow DAG execution: tasks are configured to retry twice. There are also timeouts configured per task.

#### Orchestration

Pipeline execution is orchestrated by Airflow, and scheduled to run every 3 minutes. 

The DAG is configured with `catchup=False` to avoid scheduling past missed runs, and with `max_active_runs=1` to ensure there's always only one active run, even if the previous run takes longer.

All tasks are configured with up to 2 retries, with a retry delay of 90 seconds.

Execution timeouts differ by task:

| Task              | Timeout     |
|-------------------|-------------|
| allocate batch ID | 1 minute    |
| ingest            | 2 minutes   |
| transform         | 2.5 minutes |
| refresh anomalies | 1 minute    |

```mermaid
---
title: Airflow DAG task dependencies
config:
    theme: basic
---
flowchart TD
    A[allocate_batch_id] --> B[ingest]
    B --> C[transform]
    C --> D[refresh_anomalies] 
```

#### Observability
Visibility is provided through batch-level audit records, execution logs, and Airflow's task state (as viewed in Airflow UI).

1) audit records, found in the `audit.ingestion_audit` and `audit.transformation_audit` MongoDB collections. Each record is associated with a `batch_id`, and contains the following information:
   * ingestion audit records: message counts, termination reason and cause
   * transformation audit records: number of bronze documents processed, how many failed structural and domain constraints 
   e.g.
```text
ingestion audit record:
{
  _id: ObjectId('6b083f3a6330f052c35a3b73'),
  batch_id: Long('1'),
  insert_ts: ISODate('2026-11-26T14:16:26.761Z'),
  received: Long('113'),
  inserted: Long('113'),
  termination: 'idle_exceeded',
  cause: ''
}

transformation audit record:
{
  _id: ObjectId('6b083f444c8d29917f178c9d'),
  batch_id: Long('1'),
  insert_ts: ISODate('2026-11-26T14:16:36.150Z'),
  count_raw: Long('113'),
  count_invalid_struct: Long('4'),
  count_invalid_domain: Long('6')
}
```
2) logs
   1) Docker logs, available via `docker compose logs`: logs from the long-running services 
   2) Airflow logs, found in the Airflow UI, per task instance: output captured from the task's execution, including the Spark container output 
e.g.
```text
[2026-11-26T15:09:06.715779Z] INFO - 26/11/26 15:09:06 INFO Transform$: Starting stage: transformation
[2026-11-26T15:09:06.782712Z] INFO - 26/11/26 15:09:06 INFO Transform$: Loaded configuration TransformationConfig(TransformationDetails(/opt/app/iot-devices-fleet.json),MongoConfig(connectionStr=mongodb://pipeline:###@mongo:27017/?authSource=admin),Postgresql(username=pipeline, password=###, url=jdbc:postgresql://postgres:5432/stalking)
[2026-11-26T15:09:08.596620Z] INFO - 26/11/26 15:09:08 INFO Transform$: Starting step: load raw messages
[2026-11-26T15:09:08.933738Z] INFO - 26/11/26 15:09:08 INFO Transform$: Finished step: load raw messages
[2026-11-26T15:09:08.934639Z] INFO - 26/11/26 15:09:08 INFO Transform$: Starting step: validation of structural constraints
[2026-11-26T15:09:09.618851Z] INFO - 26/11/26 15:09:09 INFO Transform$: Finished step: validation of structural constraints
[2026-11-26T15:09:09.619554Z] INFO - 26/11/26 15:09:09 INFO Transform$: Starting step: intra-batch deduplication
[2026-11-26T15:09:09.769484Z] INFO - 26/11/26 15:09:09 INFO Transform$: Finished step: intra-batch deduplication
[2026-11-26T15:09:09.770133Z] INFO - 26/11/26 15:09:09 INFO Transform$: Starting step: validation of domain constraints
[2026-11-26T15:09:10.110116Z] INFO - 26/11/26 15:09:10 INFO Transform$: Finished step: validation of domain constraints
[2026-11-26T15:09:10.110855Z] INFO - 26/11/26 15:09:10 INFO Transform$: Starting step: save to staging
[2026-11-26T15:09:13.232716Z] INFO - 26/11/26 15:09:13 INFO Transform$: Finished step: save to staging
[2026-11-26T15:09:13.232955Z] INFO - 26/11/26 15:09:13 INFO Transform$: Starting step: merge staging into final
[2026-11-26T15:09:13.252591Z] INFO - 26/11/26 15:09:13 INFO Transform$: Finished step: merge staging into final
[2026-11-26T15:09:13.252706Z] INFO - 26/11/26 15:09:13 INFO Transform$: Starting step: persist rejected to DLQ
[2026-11-26T15:09:13.890275Z] INFO - 26/11/26 15:09:13 INFO Transform$: Finished step: persist rejected to DLQ
[2026-11-26T15:09:14.491890Z] INFO - 26/11/26 15:09:14 INFO Transform$: Finished stage: transformation, summary=batchId=19, countRaw=175, countInvalidStructure=18, countInvalidDomain=6
[2026-11-26T15:09:14.492747Z] INFO - 26/11/26 15:09:14 INFO SparkContext: SparkContext is stopping with exitCode 0 from resource at Transform.scala:62.
```

### Constraints & design choices

#### Scalability
This project is designed to run on one machine; its scalability is therefore limited by the machine's capabilities.

Known limitations:
* the `bronze.raw_messages` collection can grow indefinitely, as there's no retention policy
* MongoDB and PostgreSQL run as single instances, without replication or clustering
* Mosquitto is configured with `max_queued_messages = 1000`, which is sufficient for the current simulated fleet and ingestion frequency, but may need adjustment if the number of devices increases or the ingestion frequency decreases
* Spark runs in local mode with `--driver-memory 2g`, which is more than enough for the current workload, but larger batches or a growing device fleet may require more memory and CPU
* Airflow DAG is configured with `max_active_runs=1`, preventing concurrent DAG runs; current deployment has no support for horizontal scaling

#### Security
Passwords for all services are generated during setup using `openssl rand -hex 32`. They are stored in .env, which is excluded from version control via `.gitignore`.

Mosquitto uses TLS, and the necessary certificates are also generated during setup (and need to be renewed every 365 days). It also uses ACL, already set up for the two users `setup.sh` creates.
 
Airflow DAG tasks use `private_environment` to pass secrets to their containers, preventing those environment variables from being displayed in the Airflow UI.

## Tech stack
 
* orchestration: Apache Airflow
* messaging: Eclipse Mosquitto, Eclipse Paho
* processing: Apache Spark, Scala 3
* storage: PostgreSQL (with PostGIS), MongoDB
* infrastructure: Docker
* scripting: Bash
* testing: MUnit, Testcontainers

### Choices

* Why MQTT

It is a lightweight protocol, not overly complicated. 

It also supports at-least-once delivery, with `QoS=1`, and persistent sessions which allow messages to queue.

* Why micro-batching

It provides sufficiently low latency (for this use case) while allowing measurements to be processed in batches. 

* Why MongoDB and PostgreSQL

MongoDB: stores raw messages in their original form without imposing a fixed schema

PostgreSQL: stores structured, relational data and supports constraints, transactions, upserts, and analytical queries

PostGIS: provides spatial data types and operations needed for geographic analysis

## See it run

### Prerequisites

Required tools:

- Java: 21
- SBT launcher (projects specify the version, which is downloaded automatically)
- Docker with the "docker compose" plugin
- openssl

### Running the pipeline
A setup script is provided to create the necessary directories, secrets, certificates, and configurations, and build the JARs and Docker images. Execute it by running the command (from the repository root directory):
```bash
./scripts/setup.sh
```
After successful execution (it prints each step it's undertaking, and concludes with "Finished setting up Eldritch Stalker"), start the first services with the command:
```bash
docker compose up -d mongo postgres mosquitto
```

After they have started, run the PostgreSQL database migration with the command:
```bash
docker compose run --rm flyway 
```

After that is completed, run the following script to have the pipeline subscribe to the relevant topics, so it doesn't lose any messages that are published before it's started:
```bash 
./scripts/mosquitto_subscribe.sh
```

Start Entropynator, the simulated fleet of IoT devices:
```bash
docker compose up -d entropynator
```

Start Airflow Init:
```bash
docker compose up -d airflow-init
```

After Init completes, start the rest of the Airflow services:
```bash
docker compose up -d airflow-dag-processor airflow-triggerer airflow-scheduler airflow-api-server
```
Configure the Airflow database connection for PostgreSQL by executing the script:
```bash
./scripts/configure-airflow.sh
```

Access the Airflow UI at http://localhost:8080/dags/eldritch_stalker, login with the username `ghostbusters`, and the password from here:
```bash
docker compose exec airflow-api-server \
cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Start the `eldritch-stalker` DAG. Keep Entropynator up, to publish continuously simulated measurements, providing steady input for the pipeline.

### Check outcomes
When Entropynator is terminated, it publishes a [summary file](entropynator/README.md#summary-file) of the messages it published and the expected outcome of their processing. You can use this file to check the pipeline's behaviour. The file can be found in `data/entropynator`.

Example of E2E testing with Entropynator, step by step:

1) clean the databases

Connect to MongoDB using the following command (you can find the password in `.env`):
```bash
docker compose exec -it mongo mongosh -u ghostbusters
```
Execute the script below (run `use test` if you're on a different db):
```text
.editor
db.summary.deleteMany({});
db.getSiblingDB("audit").ingestion_audit.deleteMany({});
db.getSiblingDB("audit").transformation_audit.deleteMany({});
db.getSiblingDB("dlq").rejected.deleteMany({}) ;
db.getSiblingDB("bronze").raw_messages.deleteMany({});
ctrl+d
```
Connect to the PostgreSQL DB using the following command:
```bash
docker compose exec -it postgres psql -U ghostbusters -d stalking
```
Execute the commands:
```sql
truncate silver.measurements;
truncate silver.staging_measurements;
truncate gold.anomaly_episodes;
```
2) start Entropynator, leave it running for at least a couple of minutes, and terminate it; commands:
```bash
docker compose up -d entropynator
```

```bash
docker compose stop entropynator
```
3) Trigger the `eldritch-stalker` Airflow DAG and let it do its job; have a look at ingest and transform tasks logs, in Airflow UI
```text
2026-11-17 18:13:20 [main] INFO d.e.pipeline.bronze.Ingest$ - Finished processing messages. Got 500 messages and inserted 500
...
26/11/17 16:14:32 INFO Transform$: Finished stage: transformation, summary=batchId=1, countRaw=500, countInvalidStructure=131, countInvalidDomain=145
``` 
4) Have a look at the audit records (connect to mongosh first) and compare the numbers with those found in log, by executing:
```text
db.getSiblingDB("audit").ingestion_audit.findOne()

db.getSiblingDB("audit").transformation_audit.findOne()

db.getSiblingDB("dlq").rejected.countDocuments({})

db.getSiblingDB("bronze").raw_messages.countDocuments({})
```
5) Have a look at what got in the silver layer (connect to psql first), by executing:
```text
select count(*) from silver.measurements;
```

6) Create a collection out of the Entropynator summary file, by executing:
```bash
docker compose cp data/entropynator/summary_113_1794913280094.json mongo:/tmp/summary.json
docker compose exec mongo mongoimport \
--db=test \
--collection=summary \
--file=/tmp/summary.json \
--jsonArray \
--username=ghostbusters \
--authenticationDatabase=admin
```
7) Have a look at the results (connect to mongosh first):

**NB**: counts may vary because MQTT `QoS=1` permits duplicate delivery. Treat this as more of an exercise in curiosity, rather than expecting exact count matches.

How many were rejected and how many were accepted (run `use test` if you're on different db):
```text
db.summary.aggregate([{$group: {_id: "$outcome", count: {$sum: 1}}}])
```
Messages rejected by the pipeline, grouped by rejection reason and counted:
```text
db.getSiblingDB("dlq").rejected.aggregate({ $group: {_id: "$rejection_reason", count: {$sum: 1}}}, {$sort: {_id: -1}})
```
Messages Entropynator expects to be rejected, grouped by rejection reason and counted:
```text
db.summary.aggregate({$match: {outcome: "REJECTED"}},{$group: {_id: "$reason", count: {$sum: 1}}}, {$sort: {_id: -1}})
```

### Testing
Unit and integration tests can be executed from the `pipeline` directory using:
```bash
sbt clean test
```

Coverage report can be generated using:
```bash
sbt clean coverage test coverageReport
```

## What's next?

This is the second project in a series of 3 data engineering portfolio projects.

1) [Gringotts Clearinghouse](https://github.com/af-goes-to-interviews/gringotts-clearinghouse), a schedule-driven file-based batch data pipeline triggered by cron, implemented in Scala 3 with Cats Effect
2) this one
3) [Prime Time Travelers](https://github.com/af-goes-to-interviews/prime-time-travelers), a continuous file-streaming data pipeline with a BigQuery sink, built with Scala 3 and Apache Spark