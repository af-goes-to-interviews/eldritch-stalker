package dev.eldritchstalker.pipeline.silver

import com.typesafe.scalalogging.LazyLogging
import dev.eldritchstalker.pipeline.config.Mongo
import dev.eldritchstalker.pipeline.domain.AuditDb
import dev.eldritchstalker.pipeline.silver.kit.RunSummary
import org.mongodb.scala.Document
import org.mongodb.scala.MongoClient
import org.mongodb.scala.ObservableFuture

import java.time.Instant
import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration.DurationInt
import scala.util.Using
import scala.util.control.NonFatal

object AuditHandler extends LazyLogging:
  def persist(mongo: Mongo, summary: RunSummary): Unit =
    logger.info(s"Starting step: persist audit: $summary")

    try
      Using.resource(MongoClient(mongo.connectionStr)): client =>
        Await.result(
          client
            .getDatabase(AuditDb.Name)
            .getCollection(AuditDb.TransformationCollectionName)
            .insertOne(
              Document(
                "batch_id" -> summary.batchId,
                "insert_ts" -> Date.from(Instant.now()),
                "count_raw" -> summary.countRaw,
                "count_invalid_struct" -> summary.countInvalidStructure,
                "count_invalid_domain" -> summary.countInvalidDomain,
              ),
            )
            .toFuture(),
          5.seconds,
        )

      logger.info("Finished step: persist audit")
    catch case NonFatal(e) => logger.error("Failed during step: persist audit", e)
