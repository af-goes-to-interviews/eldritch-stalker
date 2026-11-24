package dev.eldritchstalker.pipeline

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.bronze.Ingest
import dev.eldritchstalker.pipeline.domain.Trouble
import dev.eldritchstalker.pipeline.silver.Transform

object EldritchStalker extends LazyLogging:

  def main(args: Array[String]): Unit =
    println("HELLO")
    logger.info("Hello")

    if args.length != 2 then
      logger.error(s"Expected two arguments: step and batch ID, instead got ${args.mkString(", ")}.")
      sys.exit(2)
    else
      logger.info(s"Received args: ${args.mkString(", ")}")
      val choice = args.head

      args(1).toLongOption match
        case None =>
          logger.error("Batch ID argument is not a valid number")
          sys.exit(2)
        case Some(batchId) =>
          choice match
            case "ingest" =>
              thing(Ingest.run(batchId))
            case "transform" =>
              thing(Transform.run(batchId))
            case _ =>
              logger.error("Unknown choice")
              sys.exit(2)

  private def thing(result: Either[Trouble, Any]): Unit =
    sys.exit(if result.isRight then 0 else 1)
