package dev.eldritchstalker.entropynator.summary

import dev.eldritchstalker.entropynator.mqtt.MessageSummaryDto
import dev.eldritchstalker.entropynator.mqtt.SummaryDto

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

object SummaryWriter:
  private val summaries = new ConcurrentLinkedQueue[MessageSummaryDto]()

  private val homeDir: Path =
    val property = "entropynator.homeDir"

    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if Files.isWritable(path) then path
        else sys.error(s"$property system property $path is un-writeable")
      case None => sys.error(property + " system property missing")

  def add(summary: MessageSummaryDto): Unit = summaries.add(summary)

  def write(): Unit =
    Files.write(
      homeDir.resolve(s"summary_${summaries.size}_${Instant.now.toEpochMilli.toString}.json"),
      upickle.write(SummaryDto(summaries.asScala.toList).messages).getBytes(UTF_8),
    )
