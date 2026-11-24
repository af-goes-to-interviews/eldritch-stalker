FROM apache/spark:4.1.4

USER root

WORKDIR /opt/app

RUN mkdir -p /opt/app/certs

COPY pipeline/target/scala-3.3.8/eldritch-stalker.jar /opt/app/job.jar
COPY config/iot-devices-fleet.json /opt/app/iot-devices-fleet.json
COPY infrastructure/mosquitto/certs/ca.crt /opt/app/certs/ca.crt

USER spark  