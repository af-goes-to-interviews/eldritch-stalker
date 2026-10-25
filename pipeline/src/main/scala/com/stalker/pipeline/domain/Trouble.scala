package com.stalker.pipeline.domain

sealed trait Trouble

case class IngestionTrouble(msg: String) extends Trouble
