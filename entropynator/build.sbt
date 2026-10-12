ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .settings(
    name := "entropynator",
    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",
    run / fork := true,
    libraryDependencies ++= List(
      "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
      "com.lihaoyi" %% "upickle" % "4.4.3",
    ),
  )
