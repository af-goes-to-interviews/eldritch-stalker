# spectral-flow

---
./scripts/setup.sh

docker compose up -d mongo postgres mosquitto

./scripts/configure-airflow.sh
./scripts/mosquitto-subscribe.sh

docker compose up -d entropynator

docker compose up -d airflow-init

docker compose up -d airflow-dag-processor airflow-triggerer airflow-scheduler airflow-api-server 

airflow gui at:http://localhost:8080/dags/eldritch_stalker
username: ghostbusters
password: docker compose exec airflow-api-server \
  cat /opt/airflow/simple_auth_manager_passwords.json.generated



----
bunch of TODOs

_1_ coding

 
-> create users 

docker run --rm -it -v "$(pwd)/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd -c /mosquitto/config/passwd entropynator

docker run --rm -it -v "$(pwd)/infrastructure/mosquitto/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd /mosquitto/config/passwd pipeline

docker run --rm -it -v "$(pwd)/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd /mosquitto/config/passwd rogue

-> set permissions

sudo chown 1883:1883 config/passwd
sudo chmod 0600 config/passwd

sudo chown 1883:1883 config/mosquitto_acl
sudo chmod 600 config/mosquitto_acl

-> create certs 
- [x] application.conf for mqtt certs path - make that a .env entry pass just the key

openssl req -new -x509 -days 365 -nodes -newkey rsa:4096 -keyout ca.key -out ca.crt -subj "/CN=local-ca"
openssl genrsa -out server.key 2048
openssl req -new -key server.key -out server.csr -subj "/CN=localhost"
openssl x509 -req -in server.csr -CA infrastructure/mosquitto/certs/ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 365 -extfile <(printf "subjectAltName=DNS:localhost,DNS:mosquitto,IP:127.0.0.1")

sudo chown 1883:1883 certs/server.crt
sudo chmod 600 certs/server.crt 
sudo chown 1883:1883 certs/server.key
sudo chmod 600 certs/server.key

sudo chown -R 1883:1883 ./mosquitto_data

! have the pipeline subscribe, so the first batch of messages won't get lost - something like this: 
docker exec mosquitto mosquitto_sub -d --cafile mosquitto/certs/ca.crt -h localhost -p 8883  -u pipeline -P ${mqtt pswd} -i eldritch-stalker -c -q 1 -t "sensors/#" -v -W 2

check the postgres schemas and users are created? \dn+, \du

airflow Fernet key
docker run --rm ed-airflow:3.4.0 \
  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

airflow Webserver secret key -> AIRFLOW_JWT_SECRET, AIRFLOW_SECRET_KEY
openssl rand -hex 32

airflow_uid = id -u

DOCKER_GID=stat -c '%g' /var/run/docker.sock

build pipeline image:
docker build -f infrastructure/docker/Dockerfile -t ed-pipeline:latest .

airflow generated password for admin (ghostbusters) - airflow UI: 
docker compose exec airflow-api-server \
  cat /opt/airflow/simple_auth_manager_passwords.json.generated
(seP5MzucftTPHbF9)
/opt/airflow/simple_auth_manager_passwords.json.generated

check dag discovery:
docker compose exec airflow-dag-processor airflow dags list

dag logs: 
docker compose logs airflow-scheduler

for entropynator: 
mkdir -p data/entropynator
printf '\n\nUSER_ID=%s\nGROUP_ID=%s\n' "$(id -u)" "$(id -g)" >> .env

setup section:
repository = deployment root
---

create the airflow db conn:
source .env

docker compose exec airflow-scheduler \
    airflow connections add stalking_db \
    --conn-uri "postgresql://pipeline:${PIPELINE_PASSWORD}@postgres:5432/stalking"

devicerino: sbt publishLocal
entropynator and pipeline: sbt assembly

_2_ docs
- [ ] data reliability: qos 1, persistent sessions
- [ ] iot-devices-fleet.json - used by both entropynator & pipeline --> add/rm device means restart entropynator & pipeline; there's no "hot-reload"; moving a device is forbidden; log a file hash at the beginning, so the clerk can check entropynator and pipeline use the same version 
- [ ] assumption: devices are stationary and never relocated 
- [ ] limitations: mosquitto config max_queued_messages = 1000 - the subscribers connect every 3 minutes, but if the number of devices gets very very big and the 3 minutes becomes something larger, that number should also be incresead (super-ok for now), or use a queue (e.g. Kafka)
- [ ] limitations: add/remove/update device configuration not supported - sha-256 will be logged in both entropynator and pipeline/transform, but there's no automatic detection
- [ ] idempotent writes (in case of airflow retry): silver writes the df to a staging table, then the "simple non-spark" pg connectors does a "merge on conflict do nothing" to the "real silver table" -> getting rid of inter-batch duplicates, as well
- [ ] limitations: deduplication happens between structure and domain validations, so if a message is emitted multiple times with the same device ID and sequence, sometimes with a valid payload, sometimes with an invalid one, there's no guarantee that deduplication will leave behind a valid one (ordering by ingestion_ts and string payload)
- [ ] device clusters are derived at read time (it's a view) with DBSCAN at 1 km (chains can exceed 1 km); cluster ID is the smallest device_id in the cluster
- [ ] all logs go to "console", so somewhere in the airflow gui

! docs/pg -> link to the README

_3_ scripts
- [ ] setup.sh with everything
- [ ] upgrade.sh with sbt assembly and publishLocal + flyway 

setup.sh responsabilities:
- [x] Check prerequisites (Docker, Compose, OpenSSL).
- [x] Create .env from generated secrets, without overwriting existing credentials.
- [x] Create required host directories.
- [x] Generate the Mosquitto password file.
- [x] Set appropriate permissions.
- [ ] Build jars
- [ ] Validate that required configuration files exist.

- security: 
mosquitto: 2 users created in setup.sh + acl + tls
dbs: non-superuser users for pipeline + migrator
 

- e2e testing with Entropynator: 
1) clean dbs 
.editor
db.summary.deleteMany({});
db.getSiblingDB("audit").ingestion_audit.deleteMany({});
db.getSiblingDB("audit").transformation_audit.deleteMany({});
db.getSiblingDB("dlq").rejected.deleteMany({}) ;
db.getSiblingDB("bronze").raw_messages.deleteMany({});
ctrl+d

truncate silver.measurements;
truncate silver.staging_measurements;
truncate gold.anomaly_episodes;

2) run Entropynator, leave it running for a couple minutes

3) run ingest 
2026-11-17 18:13:20 [main] INFO  d.e.pipeline.bronze.Ingest$ - Finished processing messages. Got 500 messages and inserted 500

4) run transform 
26/11/17 16:14:32 INFO Transform$: Finished stage: transformation, summary=batchId=-1, countRaw=500, countInvalidStructure=131, countInvalidDomain=145

5) check the results!
db.getSiblingDB("audit").ingestion_audit.findOne()
{
  _id: ObjectId('6afc7d20d3aa24e750e36dbb'),
  batch_id: Long('-1'),
  insert_ts: ISODate('2026-11-17T16:13:20.887Z'),
  received: Long('500'),
  inserted: Long('500'),
  termination: 'idle_exceeded',
  cause: ''
}

db.getSiblingDB("audit").transformation_audit.findOne()
{
  _id: ObjectId('6afc7d6855af237173841075'),
  batch_id: Long('-1'),
  insert_ts: ISODate('2026-11-17T16:14:32.827Z'),
  count_raw: Long('500'),
  count_invalid_struct: Long('131'),
  count_invalid_domain: Long('145')
}

db.getSiblingDB("dlq").rejected.countDocuments({})
276

db.getSiblingDB("bronze").raw_messages.countDocuments({})
500

select count(*) from silver.measurements;
250

6) use entropynator's summary
docker cp /tmp/entropynator/summary_113_1794913280094.json  eldritch-stalker-mongo-1:/tmp/summary.json
docker exec eldritch-stalker-mongo-1 mongoimport \
  --db=test \
  --collection=summary \
  --file=/tmp/summary.json \
  --jsonArray \
  --username=ghostbusters \
  --password=a123 \
  --authenticationDatabase=admin

db.summary.aggregate([{$group: {_id: "$outcome", count: {$sum: 1}}}])
[ { _id: 'ACCEPTED', count: 308 }, { _id: 'REJECTED', count: 192 } ]

db.summary.aggregate({$match: {outcome: "REJECTED"}},{$group: {_id: "$reason", count: {$sum: 1}}}, {$sort: {_id_: -1}})
[
  { _id: 'NOT_SET_SEQUENCE', count: 1 },
  { _id: 'NOT_SET_TIMESTAMP', count: 13 },
  { _id: 'MISSING_SEQUENCE', count: 5 },
  { _id: 'WRONG_TYPE_TIMESTAMP', count: 8 },
  { _id: 'OUT_OF_RANGE_SEQUENCE', count: 3 },
  { _id: 'MISSING_TIMESTAMP', count: 10 },
  { _id: 'NOT_SET_DEVICE_ID', count: 9 },
  { _id: 'UNPARSEABLE_TIMESTAMP', count: 25 },
  { _id: 'MISSING_SCHEMA_VERSION', count: 4 },
  { _id: 'UNSUPPORTED_SCHEMA_VERSION', count: 12 },
  { _id: 'NOT_SET_MEASUREMENT', count: 12 },
  { _id: 'WRONG_TYPE_SCHEMA_VERSION', count: 6 },
  { _id: 'WRONG_TYPE_DEVICE_ID', count: 3 },
  { _id: 'NOT_SET_SCHEMA_VERSION', count: 4 },
  { _id: 'UNKNOWN_DEVICE_ID', count: 7 },
  { _id: 'OUT_OF_RANGE_MEASUREMENT', count: 14 },
  { _id: 'MISSING_MEASUREMENT', count: 8 },
  { _id: 'WRONG_TYPE_SEQUENCE', count: 6 },
  { _id: 'WRONG_TYPE_MEASUREMENT', count: 10 },
  { _id: 'MALFORMED_PAYLOAD', count: 20 }
  { _id: 'OUT_OF_RANGE_TIMESTAMP', count: 12 }
]

db.getSiblingDB("dlq").rejected.aggregate({ $group: {_id: "$rejection_reason", count: {$sum: 1}}}, {$sort: {_id_: -1}})
[
  { _id: 'WRONG_TYPE_TIMESTAMP', count: 8 },
  { _id: 'UNKNOWN_DEVICE_ID', count: 6 },
  { _id: 'WRONG_TYPE_SEQUENCE', count: 6 },
  { _id: 'NOT_SET_SCHEMA_VERSION', count: 4 },
  { _id: 'UNSUPPORTED_SCHEMA_VERSION', count: 12 },
  { _id: 'NOT_SET_SEQUENCE', count: 1 },
  { _id: 'OUT_OF_RANGE_TIMESTAMP', count: 7 },
  { _id: 'UNPARSEABLE_TIMESTAMP', count: 124 },
  { _id: 'WRONG_TYPE_MEASUREMENT', count: 10 },
  { _id: 'WRONG_TYPE_DEVICE_ID', count: 3 },
  { _id: 'WRONG_TYPE_SCHEMA_VERSION', count: 6 },
  { _id: 'OUT_OF_RANGE_SEQUENCE', count: 3 },
  { _id: 'NOT_SET_DEVICE_ID', count: 9 },
  { _id: 'NOT_SET_MEASUREMENT', count: 12 },
  { _id: 'MALFORMED_PAYLOAD', count: 47 },
  { _id: 'NOT_SET_TIMESTAMP', count: 13 },
  { _id: 'OUT_OF_RANGE_MEASUREMENT', count: 5 }
]

-----------
_3_ misc notes

- extractor will just connect every 3 minutes and retrieve everything it finds (as long as it takes < 60s or what's configured)

-----------
_4_ future phase
- ts field name configurable per device type

-----------
tech stack: 
- eclipse paho: communicate with mqtt
- upickle: json handler
- pureconfig: configuration file reader

- docker
- mosquitto mqtt broker
- mongodb
- postgresql

-----------
_cmds for debugging_
docker exec -it mosquitto mosquitto_sub -u pipeline -P X -t "test/scala" -v 
docker exec -it mosquitto mosquitto_sub -d --cafile mosquitto/certs/ca.crt -h localhost -p 8883 -u pipeline -P X -i pipeline-test -c -q 1 -t "test/#" -v 
