# spectral-flow

----
bunch of TODOs

_1_ coding

- [ ] get these into a setup.sh
- [ ] use the coloured logging from gringotts
- [ ] use passwords from .env to generate mosquitto passwd file
- [ ] entropynator_run.sh -> system property: -Dentropynator.env=a/b/.env
- [ ] @silver: order of validations (also document them) to avoid ambiguity
- [ ] @silver: validation of ranges for measuremnt per device type unit (e.g. temperature in celsius in [-50, 50])

-> create users 

docker run --rm -it -v "$(pwd)/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd -c /mosquitto/config/passwd entropynator

docker run --rm -it -v "$(pwd)/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd /mosquitto/config/passwd pipeline

docker run --rm -it -v "$(pwd)/config:/mosquitto/config" eclipse-mosquitto:2 \
  mosquitto_passwd /mosquitto/config/passwd rogue

-> set permissions

sudo chown 1883:1883 config/passwd
sudo chmod 0600 config/passwd

sudo chown 1883:1883 config/mosquitto_acl
sudo chmod 600 config/mosquitto_acl

-> create certs 

openssl req -new -x509 -days 365 -nodes -newkey rsa:4096 -keyout ca.key -out ca.crt -subj "/CN=local-ca"
openssl genrsa -out server.key 2048
openssl req -new -key server.key -out server.csr -subj "/CN=localhost"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 365 -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1")

sudo chown 1883:1883 certs/server.crt
sudo chmod 600 certs/server.crt 
sudo chown 1883:1883 certs/server.key
sudo chmod 600 certs/server.key

sudo chown -R 1883:1883 ./mosquitto_data

! have the pipeline subscribe, so the first batch of messages won't get lost - something like this: 
docker exec mosquitto mosquitto_sub -d --cafile mosquitto/certs/ca.crt -h localhost -p 8883  -u pipeline -P ${mqtt pswd} -i eldritch-stalker -c -q 1 -t "sensors/#" -v -W 2

check the postgres schemas and users are created? \dn+, \du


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

_3_ scripts
- [ ] setup.sh with everything
- [ ] upgrade.sh with sbt assembly and publishLocal + flyway 

- security: 
mosquitto: 2 users created in setup.sh + acl + tls
dbs: non-superuser users for pipeline + migrator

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
