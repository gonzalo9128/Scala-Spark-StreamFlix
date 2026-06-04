package com.streamflix.utils

import com.streamflix.config.AppConfig
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

object DataLoader {

  val moviesSchema = StructType(Array(
    StructField("id", LongType, nullable = false),
    StructField("title", StringType, nullable = false),
    StructField("genres", StringType, nullable = true),
    StructField("subscription_price", StringType, nullable = true),
    StructField("release_date", StringType, nullable = true),
    StructField("country", StringType, nullable = true)
  ))

  def loadMovies(spark: SparkSession): DataFrame = {
    spark.read
      .option("header", "true")
      .option("mode", "DROPMALFORMED")
      .schema(moviesSchema)
      .csv(AppConfig.moviesMetadataPath)
      .withColumn("subscription_price",
        regexp_replace(col("subscription_price"), "\\$", "").cast(DoubleType))
      .withColumn("genres",
        when(col("genres").isNull, "Unknown").otherwise(col("genres")))
  }
}