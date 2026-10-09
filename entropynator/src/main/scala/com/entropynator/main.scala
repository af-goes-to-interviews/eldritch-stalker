package com.entropynator

import org.eclipse.paho.client.mqttv3.*
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.cert.CertificateFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import scala.jdk.CollectionConverters.*
import scala.util.Using

def loadDotEnv(path: Path): Map[String, String] =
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

val dotEnv: Map[String, String] =
  val key = "entropynator.env"
  println(s"Looking for key: [$key]")
  println(s"Exact match present? ${sys.props.contains(key)}")
  println("All keys that look similar:")
  sys.props.keys.filter(_.toLowerCase.contains(key.toLowerCase)).foreach(k => println(s"  [$k] = ${sys.props(k)}"))
  println(s"Raw System.getProperty: ${System.getProperty(key)}")

  sys.props.get("entropynator.env") match
    case Some(p) =>
      val path = Path.of(p)
      if !Files.isRegularFile(path) then sys.error(s".env file not found at location $path")
      loadDotEnv(path)
    case None => sys.error("entropynator.env system variable is missing")

val certs: Path = sys.props.get("entropynator.certs") match
  case Some(p) =>
    val path = Path.of(p)
    if !Files.isReadable(path) then sys.error(s"ca.crt not found at location $path")
    else path
  case None => sys.error("entropynator.certs system variable is missing")

def sslContext(caPath: Path): SSLContext =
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

@main
def main(): Unit =
  val broker = "ssl://localhost:8883"
  val clientId = "scala3-publisher"
  val topic = "test/scala"
  val payload = "Hello from Scala 3 + Paho!"
  val qos = 1

  val client = MqttClient(broker, clientId, MemoryPersistence())
  val options = new MqttConnectOptions()
  options.setCleanSession(true)
  options.setAutomaticReconnect(true)
  options.setHttpsHostnameVerificationEnabled(true)
  options.setUserName(dotEnv("MQTT_ENTROPYNATOR_USR"))
  options.setPassword(dotEnv("MQTT_ENTROPYNATOR_PSWD").toCharArray)
  options.setSocketFactory(sslContext(certs).getSocketFactory)

  try
    println(s"Connecting to $broker ...")
    client.connect(options)
    println("Connected!")

    val message = new MqttMessage(payload.getBytes("UTF-8"))
    message.setQos(qos)
    // message.setRetained(true)          

    client.publish(topic, message)
    println(s"Published → topic='$topic'  payload='$payload'")

    client.disconnect()
    client.close()
    println("Disconnected.")
  catch
    case e: MqttException =>
      System.err.println(s"MQTT error: ${e.getMessage}")
      e.printStackTrace()
