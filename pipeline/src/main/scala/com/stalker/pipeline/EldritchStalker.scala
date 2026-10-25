package com.stalker.pipeline

import com.stalker.pipeline.bronze.Ingest
import com.typesafe.scalalogging.LazyLogging

object EldritchStalker extends LazyLogging:

  @main
  def main(): Unit =
    logger.info("Hello")
    Ingest.run()
