package dev.eldritchstalker.pipeline.gold.integration.kit

import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

object TsGen:

  def ts(i: Instant): Instant = i.truncatedTo(ChronoUnit.MILLIS)

  def ts(month: Int, day: Int): Instant =
    LocalDate.of(2026, month, day).atTime(0, 0).atZone(ZoneOffset.UTC).toInstant

  def ts(month: Int, day: Int)(hour: Int, minutes: Int): Instant =
    LocalDate.of(2026, month, day).atTime(hour, minutes).atZone(ZoneOffset.UTC).toInstant

class TsLdGen(ld: LocalDate):
  def ts(hour: Int, minutes: Int): Instant = ld.atTime(hour, minutes).atZone(ZoneOffset.UTC).toInstant

  def ts: Instant = ld.atTime(11, 11).atZone(ZoneOffset.UTC).toInstant

  def ts(addDays: Int)(hour: Int, minutes: Int): Instant =
    ld.plus(addDays, ChronoUnit.DAYS).atTime(hour, minutes).atZone(ZoneOffset.UTC).toInstant

  def plusMonths(addMonths: Int): Instant =
    ld.plus(addMonths, ChronoUnit.MONTHS).atTime(11, 11).atZone(ZoneOffset.UTC).toInstant

  def minusMonths(addMonths: Int): Instant =
    ld.minus(addMonths, ChronoUnit.MONTHS).atTime(11, 11).atZone(ZoneOffset.UTC).toInstant
