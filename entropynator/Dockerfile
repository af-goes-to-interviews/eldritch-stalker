FROM alpine/java:21-jre

RUN addgroup -S -g 12345 entropynator && \
    adduser -S -u 12345 -G entropynator entropynator

WORKDIR /app 

COPY entropynator/target/scala-3.3.8/entropynator.jar /app/entropynator.jar
COPY config/iot-devices-fleet.json /app/config/iot-devices-fleet.json
COPY infrastructure/mosquitto/certs/ca.crt /app/certs/ca.crt

USER entropynator

ENTRYPOINT ["java", "-jar", "/app/entropynator.jar"]
