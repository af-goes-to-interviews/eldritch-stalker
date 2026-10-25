package dev.eldritchstalker.pipeline.domain

sealed trait Trouble

case class IngestionTrouble(msg: String) extends Trouble
