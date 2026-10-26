package dev.eldritchstalker.pipeline.bronze.source

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.config.Mqtt
import org.eclipse.paho.client.mqttv3.IMqttMessageListener
import org.eclipse.paho.client.mqttv3.MqttCallback
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.nio.file.Files
import java.security.KeyStore
import java.security.cert.CertificateFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import scala.util.Using

class MqttSubscriber(config: Mqtt) extends LazyLogging:
  private val QosAtLeastOnce = 1
  private val client =
    MqttClient(config.serverUri, config.clientId, MemoryPersistence())

  def configure(callback: MqttCallback): Unit =
    client.setCallback(callback)

  def connect(): Unit =
    logger.info(s"Connecting to ${client.getClientId}")
    client.connect(clientOptions)
    logger.info(s"Connected to ${client.getClientId}")

  def subscribe(topic: String): Unit = client.subscribe(topic)

  def subscribe(topic: String, listener: IMqttMessageListener): Unit =
    client.subscribe(topic, listener)

  def disconnect(): Unit =
    if client.isConnected then client.disconnect()
    client.close()

  private val clientOptions: MqttConnectOptions =
    val options = new MqttConnectOptions()
    options.setCleanSession(false)
    options.setAutomaticReconnect(true)
    options.setConnectionTimeout(10)
    options.setKeepAliveInterval(30)
    options.setHttpsHostnameVerificationEnabled(true)
    options.setUserName(config.auth.username)
    options.setPassword(config.auth.password.toCharArray)
    options.setSocketFactory(socketFactory)

    options

  private def socketFactory =
    val ca = Using.resource(Files.newInputStream(config.auth.caCert)): in =>
      CertificateFactory.getInstance("X.509").generateCertificate(in)
    val trustStore = KeyStore.getInstance(KeyStore.getDefaultType)
    trustStore.load(null, null)
    trustStore.setCertificateEntry("local-ca", ca)
    val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    tmf.init(trustStore)
    val ctx = SSLContext.getInstance("TLS")
    ctx.init(null, tmf.getTrustManagers, null)

    ctx.getSocketFactory
