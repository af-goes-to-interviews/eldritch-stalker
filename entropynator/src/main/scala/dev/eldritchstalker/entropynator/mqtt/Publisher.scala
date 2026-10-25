package dev.eldritchstalker.entropynator.mqtt

import com.typesafe.scalalogging.LazyLogging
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

object Publisher extends LazyLogging:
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
    val property = "entropynator.env"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if !Files.isRegularFile(path) then sys.error(s".env file not found at location $path")
        loadDotEnv(path)
      case None => sys.error(property + " system property is missing")

  private val certs: Path =
    val property = "entropynator.certs"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if !Files.isReadable(path) then sys.error(s"ca.crt not found at location $path")
        else path
      case None => sys.error(property + " system property is missing")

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
    MqttClient("ssl://localhost:8883", "entropynator", MemoryPersistence())

  def connect(): Unit =
    try
      logger.info(s"Connecting to ${publisher.getClientId}")
      publisher.connect(clientOptions)
      logger.info(s"Connected ")

    catch
      case e: MqttException =>
        logger.error(s"Could not connect to ${publisher.getClientId}", e)
        throw e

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

  def publish(payload: Array[Byte], topic: String): Unit =
    try
      val message = new MqttMessage(payload)
      message.setQos(1)

      publisher.publish(topic, message)
    catch
      case e: MqttException =>
        logger.error(s"Could not publish to topic $topic", e)

  def disconnect(): Unit =
    if publisher.isConnected then publisher.disconnect()
    publisher.close()
