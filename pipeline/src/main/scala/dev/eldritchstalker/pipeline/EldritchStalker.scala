package dev.eldritchstalker.pipeline

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.Ingest

object EldritchStalker extends LazyLogging:

  @main
  def main(): Unit =
    logger.info("Hello")
    Ingest.run()
