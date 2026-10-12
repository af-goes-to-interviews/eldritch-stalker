package com.entropynator.mqtt

import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.cert.CertificateFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import scala.jdk.CollectionConverters.CollectionHasAsScala
import scala.util.Using

object Publisher:
  private def loadDotEnv(path: Path): Map[String, String] =
    Files
      .readAllLines(path)
      .asScala
      .iterator
      .map(_.trim)
      .filter(l => l.nonEmpty && !l.startsWith("#") && l.contains("="))
      .map: line =>
        val Array(k, v) = line.split("=", 2)
        k.trim -> v.trim.stripPrefix("\"").stripSuffix("\"")
      .toMap

  private val dotEnv: Map[String, String] =
    sys.props.get("entropynator.env") match
      case Some(p) =>
        val path = Path.of(p)
        if !Files.isRegularFile(path) then sys.error(s".env file not found at location $path")
        loadDotEnv(path)
      case None => sys.error("entropynator.env system variable is missing")

  private val certs: Path = sys.props.get("entropynator.certs") match
    case Some(p) =>
      val path = Path.of(p)
      if !Files.isReadable(path) then sys.error(s"ca.crt not found at location $path")
      else path
    case None => sys.error("entropynator.certs system variable is missing")

  private def sslContext(caPath: Path): SSLContext =
    val ca = Using.resource(Files.newInputStream(caPath)): in =>
      CertificateFactory.getInstance("X.509").generateCertificate(in)
    val trustStore = KeyStore.getInstance(KeyStore.getDefaultType)
    trustStore.load(null, null)
    trustStore.setCertificateEntry("local-ca", ca)
    val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    tmf.init(trustStore)
    val ctx = SSLContext.getInstance("TLSv1.3")
    ctx.init(null, tmf.getTrustManagers, null)

    ctx

  private val publisher: MqttClient =
    val broker = "ssl://localhost:8883"
    val clientId = "scala3-publisher"
    val topic = "test/scala"
    val payload = "Hi!"
    val qos = 1

    val client = MqttClient(broker, clientId, MemoryPersistence())

    client

  private val clientOptions: MqttConnectOptions =
    val options = new MqttConnectOptions()
    options.setCleanSession(true)
    options.setAutomaticReconnect(true)
    options.setConnectionTimeout(10)
    options.setKeepAliveInterval(30)
    options.setHttpsHostnameVerificationEnabled(true)
    options.setUserName(dotEnv("MQTT_ENTROPYNATOR_USR"))
    options.setPassword(dotEnv("MQTT_ENTROPYNATOR_PSWD").toCharArray)
    options.setSocketFactory(sslContext(certs).getSocketFactory)

    options

  def publish(payload: String, topic: String): Unit =
    val client = Publisher.publisher

    try
      println(s"Connecting to ${client.getClientId} ...")
      client.connect(clientOptions)
      println("Connected!")

      val message = new MqttMessage(payload.getBytes("UTF-8"))
      message.setQos(1)

      client.publish(topic, message)
      println(s"Published → topic='$topic'  payload='$payload'")

      client.disconnect()
      client.close()
      println("Disconnected.")
    catch
      case e: MqttException =>
        System.err.println(s"MQTT error: ${e.getMessage}")
        e.printStackTrace()
