package dev.eldritchstalker.pipeline.config

import pureconfig.ConfigReader

import java.nio.file.Path

case class IngestionConfig(ingestion: IngestionDetails, mqtt: Mqtt, mongo: Mongo) derives ConfigReader

case class TransformationConfig(mongo: Mongo) derives ConfigReader

case class IngestionDetails(maxIdleDuration: Int, maxTotalDuration: Int) derives ConfigReader

case class Mqtt(clientId: String, serverUri: String, auth: MqttAuth) derives ConfigReader

case class MqttAuth(username: String, password: String, caCert: Path) derives ConfigReader:
  override def toString: String = s"MqttAuth($username, ###, $caCert"

case class Mongo(connectionStr: String) derives ConfigReader:
  override def toString: String =
    s"MongoConfig(connectionStr=${connectionStr.replaceAll("(mongodb:[^:]+:)[^@]+(@.*)", "$1###$2")})"
