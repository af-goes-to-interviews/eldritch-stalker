package dev.eldritchstalker.pipeline.domain

sealed trait Trouble

case class IngestionTrouble(msg: String) extends Trouble
case class TransformationTrouble(msg: String) extends Trouble
case class LoadTrouble(msg: String) extends Trouble
