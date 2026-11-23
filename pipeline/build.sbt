import sbtassembly.MergeStrategy

ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .settings(
    name := "pipeline",
    version := "1.0",
    scalaVersion := "3.3.8",
    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",
    run / fork := true,

    Compile / run / javaOptions += "-Des.homeDir=/tmp/pipeline", // TODO: remove me

    Test / fork := true,
    Test / parallelExecution := false,
    Test / unmanagedResourceDirectories += baseDirectory.value.getParentFile / "infrastructure" / "flyway" / "scripts",

    assembly / assemblyJarName := "eldritch-stalker.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "module-info.class"                  => MergeStrategy.discard
      case other                                => (assembly / assemblyMergeStrategy).value(other)
    },
    dependencyOverrides += "org.mongodb" % "mongodb-driver-sync" % "5.13.0",
    libraryDependencies ++= Seq(
      "dev.eldritchstalker" %% "devicerino" % "0.0.8",

      "com.github.pureconfig" %% "pureconfig-core" % "0.17.11",
      "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
      "com.lihaoyi" %% "upickle" % "4.4.3",

      "org.mongodb.scala" %% "mongo-scala-driver" % "5.13.0",
      "org.postgresql" % "postgresql" % "42.7.14",

      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6",
      "ch.qos.logback" % "logback-classic" % "1.6.6",

      ("org.apache.spark" %% "spark-sql" % "4.1.4" % Provided).cross(CrossVersion.for3Use2_13),
      "org.mongodb.spark" % "mongo-spark-connector_2.13" % "11.1.0",

      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.scalacheck" %% "scalacheck" % "1.20.0" % Test,
      "com.dimafeng" %% "testcontainers-scala-munit" % "0.44.1" % Test,
      "com.dimafeng" %% "testcontainers-scala-mongodb" % "0.44.1" % Test,
      "com.dimafeng" %% "testcontainers-scala-postgresql" % "0.44.1" % Test,
      "org.testcontainers" % "testcontainers" % "2.0.5" % Test,
    ),
  )
