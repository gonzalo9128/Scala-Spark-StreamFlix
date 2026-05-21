package com.streamflix.processor

import com.streamflix.config.AppConfig
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

object Modulo3Processor {
  def run(spark: SparkSession): Unit = {

    // Dataset de logs: simulamos reproducciones de usuarios
    val logsData = Seq(
      (1, 1, 90), (2, 3, 45), (3, 1, 120), (4, 5, 60),
      (5, 2, 30), (6, 1, 110), (7, 4, 75), (8, 3, 95),
      (9, 2, 55), (10, 5, 80)
    )
    val logsDF = spark.createDataFrame(logsData)
      .toDF("user_id", "movie_id", "duration_watched")

    // Cargamos el catálogo de películas
    val customSchema = StructType(Array(
      StructField("id", LongType, nullable = false),
      StructField("title", StringType, nullable = false),
      StructField("genres", StringType, nullable = true),
      StructField("subscription_price", StringType, nullable = true),
      StructField("release_date", StringType, nullable = true),
      StructField("country", StringType, nullable = true)
    ))

    val moviesDF = spark.read
      .option("header", "true")
      .option("mode", "DROPMALFORMED")
      .schema(customSchema)
      .csv(AppConfig.moviesMetadataPath)

    // Broadcast Join: movies es pequeña, la enviamos a todos los ejecutores
    val enrichedDF = logsDF.join(
      broadcast(moviesDF),
      logsDF("movie_id") === moviesDF("id"),
      "inner"
    )

    // Explotar géneros: si una peli es Action|Sci-Fi cuenta para ambos
    val genreMetricsDF = enrichedDF
      .withColumn("genre", explode(split(col("genres"), "\\|")))
      .groupBy("genre")
      .agg(sum("duration_watched").alias("total_minutos"))
      .orderBy(col("total_minutos").desc)

    // Validación
    println("=== PLAN DE EJECUCIÓN ===")
    enrichedDF.explain()

    println("=== GÉNEROS MÁS VISTOS ===")
    genreMetricsDF.show()
  }
}