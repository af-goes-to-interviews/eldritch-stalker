package dev.eldritchstalker.pipeline.config

import pureconfig.ConfigReader

import java.nio.file.Path

case class IngestionConfig(ingestion: IngestionDetails, mqtt: Mqtt, mongo: Mongo) derives ConfigReader

case class TransformationConfig(transformation: TransformationDetails, mongo: Mongo, postgresql: Postgresql)
    derives ConfigReader

case class IngestionDetails(maxIdleDuration: Int, maxTotalDuration: Int) derives ConfigReader

case class Mqtt(clientId: String, serverUri: String, auth: MqttAuth) derives ConfigReader

case class MqttAuth(username: String, password: String, caCert: Path) derives ConfigReader:
  override def toString: String = s"MqttAuth($username, ###, $caCert"

case class Mongo(connectionStr: String) derives ConfigReader:
  override def toString: String =
    s"MongoConfig(connectionStr=${connectionStr.replaceAll("(mongodb:[^:]+:)[^@]+(@.*)", "$1###$2")})"

case class Postgresql(username: String, password: String, url: String) derives ConfigReader:
  override def toString: String = s"Postgresql(username=$username, password=###, url=$url"

case class TransformationDetails(devicesConfigPath: String)
