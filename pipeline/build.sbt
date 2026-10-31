import sbtassembly.MergeStrategy

ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .settings(
    name := "pipeline",
    version := "1.0",
    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",
    run / fork := true,

    Test / fork := true,
    Test / parallelExecution := false,

    assembly / assemblyJarName := "eldritch-stalker.jar",
    assembly / assemblyMergeStrategy := {
      case "module-info.class" => MergeStrategy.discard
      case x                   => MergeStrategy.first
    },

    libraryDependencies ++= Seq(
      "com.github.pureconfig" %% "pureconfig-core" % "0.17.11",
      "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
      "com.lihaoyi" %% "upickle" % "4.4.3",

      "org.mongodb.scala" %% "mongo-scala-driver" % "5.13.0",

      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6",
      "ch.qos.logback" % "logback-classic" % "1.6.6",

      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.scalacheck" %% "scalacheck" % "1.20.0" % Test,
      "com.dimafeng" %% "testcontainers-scala-munit" % "0.44.1" % Test,
      "com.dimafeng" %% "testcontainers-scala-mongodb" % "0.44.1" % Test,
      "org.testcontainers" % "testcontainers" % "2.0.5" % Test,
    ),
  )
