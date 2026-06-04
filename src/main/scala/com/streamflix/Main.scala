package com.streamflix

import com.streamflix.processor._
import com.streamflix.utils.SparkUtils

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkUtils.createSession()
    spark.sparkContext.setLogLevel("ERROR")

    val modulo = if (args.nonEmpty) args(0) else "all"

    modulo match {
      case "1" => Modulo1Processor.run(spark)
      case "2" => Modulo2Processor.run(spark)
      case "3" => Modulo3Processor.run(spark)
      case "4" => Modulo4Processor.run(spark)
      case "5" => Modulo5Processor.run(spark)
      case "all" =>
        Modulo1Processor.run(spark)
        Modulo2Processor.run(spark)
        Modulo3Processor.run(spark)
      case _ => println(s"Módulo '$modulo' no reconocido. Usa: 1, 2, 3 o all")
    }

    spark.stop()
  }
}