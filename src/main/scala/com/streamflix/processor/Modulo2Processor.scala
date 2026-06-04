package com.streamflix.processor

import com.streamflix.utils.DataLoader
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Modulo2Processor {
  def run(spark: SparkSession): Unit = {

    val moviesDF = DataLoader.loadMovies(spark)

    println("=== SCHEMA FINAL ===")
    moviesDF.printSchema()

    println("=== 5 FILAS LIMPIAS ===")
    moviesDF.show(5)

    println("=== ANÁLISIS DE NULOS ===")
    moviesDF.select(moviesDF.columns.map(c =>
      sum(when(col(c).isNull, 1).otherwise(0)).alias(c)
    ): _*).show()

    println("=== PRECISIÓN DOUBLE ===")
    println(0.1 + 0.2)
  }
}