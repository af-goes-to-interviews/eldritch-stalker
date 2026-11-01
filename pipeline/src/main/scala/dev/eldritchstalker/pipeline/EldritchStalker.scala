package dev.eldritchstalker.pipeline

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.Ingest
import dev.eldritchstalker.pipeline.silver.Transform

object EldritchStalker extends LazyLogging:

  def main(args: Array[String]): Unit =
    println("HELLO")
    logger.info("Hello")

    args.headOption match
      case Some(choice) =>
        choice match
          case "ingest" =>
            val result = Ingest.run()
            sys.exit(if result.isRight then 0 else 1)
          case "transform" => Transform.run()
          case _           =>
            logger.error("Unknown choice")
            sys.exit(2)
      case None =>
        logger.error("Choice was not supplied")
        sys.exit(2)
