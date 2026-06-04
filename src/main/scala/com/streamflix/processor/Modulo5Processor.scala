package com.streamflix.processor

import com.streamflix.config.AppConfig
import com.streamflix.utils.DataLoader
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SaveMode

object Modulo5Processor {
  def run(spark: SparkSession): Unit = {

    // Cargamos el catálogo limpio reutilizando DataLoader
    val moviesDF = DataLoader.loadMovies(spark)

    // Extraemos el año de release_date como columna de partición
    // Las fechas inválidas darán null, que Spark gestiona como partición separada
    val finalDF = moviesDF
      .withColumn("year", year(to_date(col("release_date"), "yyyy-MM-dd")))


    // Crear el directorio manualmente para evitar el problema de winutils
    import java.nio.file.{Files, Paths}
    val outputDir = Paths.get("C:/tmp/analytics_warehouse")
    if (!Files.exists(outputDir)) {
      Files.createDirectories(outputDir)
    }

    // Deshabilitar permisos POSIX para Windows
    spark.sparkContext.hadoopConfiguration.set(
      "mapreduce.fileoutputcommitter.algorithm.version", "2"
    )
    spark.sparkContext.hadoopConfiguration.set(
      "mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true"
    )

    // Escribimos en Parquet particionado por year y country
    // Overwrite para sobreescribir si ya existe
    finalDF.write
      .mode(SaveMode.Append)
      .partitionBy("year", "country")
      .parquet("C:/tmp/analytics_warehouse")

    println("=== ESCRITURA COMPLETADA ===")
    println(s"Datos guardados en: ${AppConfig.outputPath}/analytics_warehouse")
    
  }
}