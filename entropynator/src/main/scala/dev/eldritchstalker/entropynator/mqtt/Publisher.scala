package dev.eldritchstalker.entropynator.mqtt

import com.typesafe.scalalogging.LazyLogging
import org.eclipse.paho.client.mqttv3.{ MqttClient, MqttConnectOptions, MqttException, MqttMessage }
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.nio.file.{ Files, Path }
import java.security.KeyStore
import java.security.cert.CertificateFactory
import javax.net.ssl.{ SSLContext, TrustManagerFactory }
import scala.util.Using

object Publisher extends LazyLogging:
  private val certs: Path =
    val property = "entropynator.certs"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if !Files.isReadable(path) then sys.error(s"ca.crt not found at location $path")
        else path
      case None => sys.error(property + " system property is missing")

  private val mqttUsername: String =
    strProperty("entropynator.mqtt.username")

  private val mqttPassword: String =
    strProperty("entropynator.mqtt.password")

  private def strProperty(name: String): String =
    sys.props.get(name) match
      case Some(str) => str
      case None      => sys.error(s"$name system property is missing")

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
    MqttClient("ssl://mosquitto:8883", "entropynator", MemoryPersistence())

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
    options.setUserName(mqttUsername)
    options.setPassword(mqttPassword.toCharArray)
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
