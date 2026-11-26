ThisBuild / scalaVersion := "3.3.8"
ThisBuild / organization := "dev.eldritchstalker"

lazy val root = (project in file("."))
  .settings(
    name := "devicerino",
    version := "0.0.9",
    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",
    run / fork := true,
    libraryDependencies ++= Seq(
      "com.lihaoyi" %% "upickle" % "4.4.3",
      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6",
      "ch.qos.logback" % "logback-classic" % "1.6.5",
    ),
  )
