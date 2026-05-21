package com.streamflix.processor

import com.streamflix.config.AppConfig
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

object Modulo2Processor {
  def run(spark: SparkSession): Unit = {

    // Definición del schema manual
    // No usamos inferSchema porque queremos control total sobre los tipos
    // subscription_price viene como String porque tiene el símbolo $
    val customSchema = StructType(Array(
      StructField("id", LongType, nullable = false),
      StructField("title", StringType, nullable = false),
      StructField("genres", StringType, nullable = true),
      StructField("subscription_price", StringType, nullable = true),
      StructField("release_date", StringType, nullable = true),
      StructField("country", StringType, nullable = true)
    ))

    // Carga del CSV con modo DROPMALFORMED
    // Las filas que no cumplan el schema se descartan automáticamente
    val moviesDF = spark.read
      .option("header", "true")
      .option("mode", "DROPMALFORMED")
      .schema(customSchema)
      .csv(AppConfig.moviesMetadataPath)

    // Limpiar precio: quitar $ y castear a Double
    val cleanDF = moviesDF
      .withColumn("subscription_price",
        regexp_replace(col("subscription_price"), "\\$", "").cast(DoubleType))

    // Reemplazar nulos en genres por "Unknown"
    val finalDF = cleanDF
      .withColumn("genres", when(col("genres").isNull, "Unknown").otherwise(col("genres")))

    // Validación: mostrar schema y 5 filas limpias
    println("=== SCHEMA FINAL ===")
    finalDF.printSchema()

    println("=== 5 FILAS LIMPIAS ===")
    finalDF.show(5)

    // Análisis de nulos
    println("=== ANÁLISIS DE NULOS ===")
    finalDF.select(finalDF.columns.map(c =>
      sum(when(col(c).isNull, 1).otherwise(0)).alias(c)
    ): _*).show()

    // Pregunta reflexiva: DoubleType vs DecimalType
    println("=== PRECISIÓN DOUBLE ===")
    println(0.1 + 0.2)
  }
}