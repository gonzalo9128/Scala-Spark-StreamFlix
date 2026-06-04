package com.streamflix.processor

import com.streamflix.config.AppConfig
import com.streamflix.utils.DataLoader
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Modulo3Processor {
  def run(spark: SparkSession): Unit = {

    val logsData = Seq(
      (1, 1, 90), (2, 3, 45), (3, 1, 120), (4, 5, 60),
      (5, 2, 30), (6, 1, 110), (7, 4, 75), (8, 3, 95),
      (9, 2, 55), (10, 5, 80)
    )
    val logsDF = spark.createDataFrame(logsData)
      .toDF("user_id", "movie_id", "duration_watched")

    val moviesDF = DataLoader.loadMovies(spark)

    val enrichedDF = logsDF.join(
      broadcast(moviesDF),
      logsDF("movie_id") === moviesDF("id"),
      "inner"
    )

    val genreMetricsDF = enrichedDF
      .withColumn("genre", explode(split(col("genres"), "\\|")))
      .groupBy("genre")
      .agg(sum("duration_watched").alias("total_minutos"))
      .orderBy(col("total_minutos").desc)

    println("=== PLAN DE EJECUCIÓN ===")
    enrichedDF.explain()

    println("=== GÉNEROS MÁS VISTOS ===")
    genreMetricsDF.show()
  }
}