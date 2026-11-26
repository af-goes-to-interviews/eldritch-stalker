import sbtassembly.MergeStrategy

ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .settings(
    name := "entropynator",
    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",
    run / fork := true,

    assembly / assemblyJarName := "entropynator.jar",
    assembly / assemblyMergeStrategy := {
      case "module-info.class" => MergeStrategy.discard
      case path => (assembly / assemblyMergeStrategy).value(path)
    },

    libraryDependencies ++= Seq(
      "dev.eldritchstalker" %% "devicerino" % "0.0.9",
      "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
      "com.lihaoyi" %% "upickle" % "4.4.3",
      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6",
      "ch.qos.logback" % "logback-classic" % "1.6.5",
    ),
  )
