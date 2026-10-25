package dev.eldritchstalker.pipeline.config

import pureconfig.ConfigReader

import java.nio.file.Path

case class IngestionConfig(maxIdleDuration: Int, maxTotalDuration: Int, mqtt: MqttConfig) derives ConfigReader

case class MqttConfig(clientId: String, serverUri: String, auth: MqttAuth) derives ConfigReader

case class MqttAuth(username: String, password: String, caCert: Path) derives ConfigReader:
  override def toString: String = s"MqttAuth($username, ###, $caCert"
