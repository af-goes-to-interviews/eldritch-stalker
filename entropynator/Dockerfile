FROM alpine/java:21-jre

ARG USER_ID
ARG GROUP_ID

RUN addgroup -S -g "$GROUP_ID" entropynator && \
    adduser -S -u "$USER_ID" -G entropynator entropynator

WORKDIR /app
RUN mkdir output && chown entropynator:entropynator output

COPY entropynator/target/scala-3.3.8/entropynator.jar /app/entropynator.jar
COPY config/iot-devices-fleet.json /app/config/iot-devices-fleet.json
COPY infrastructure/mosquitto/certs/ca.crt /app/certs/ca.crt

USER entropynator

ENTRYPOINT ["java", "-jar", "/app/entropynator.jar"]
