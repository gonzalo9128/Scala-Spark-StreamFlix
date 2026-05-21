package com.streamflix.processor

import com.streamflix.config.AppConfig
import org.apache.spark.sql.SparkSession

object Modulo1Processor {
  def run(spark: SparkSession): Unit = {

    val sc = spark.sparkContext

    // Se lee el archivo de logs como RDD (una línea = un elemento)
    val rawLogsRDD = sc.textFile(AppConfig.serverLogsPath)

    // Tarea 1: filtrar solo las líneas que empiecen por [ERROR] o [INFO]
    val validLogsRDD = rawLogsRDD.filter(line =>
      line.startsWith("[ERROR]") || line.startsWith("[INFO]")
    )

    // Tarea 2: mapear cada línea a una tupla (Nivel, Mensaje)
    val parsedLogsRDD = validLogsRDD.map(line => {
      val level = line.substring(1, line.indexOf("]"))
      val message = line.substring(line.indexOf("]") + 2)
      (level, message)
    })

    // Tarea 3: contar cuántos errores 503 ocurrieron
    val errors503 = parsedLogsRDD
      .filter { case (level, msg) => level == "ERROR" && msg.contains("503") }
      .count()

    // Tarea 4: calcular porcentaje de errores sobre el total válidos
    val totalValid = validLogsRDD.count()
    val discarded = rawLogsRDD.count() - totalValid
    val errorPct = (errors503.toDouble / totalValid) * 100

    println(s"Líneas descartadas: $discarded")
    println(s"Errores 503: $errors503")
    println(s"Porcentaje de errores: $errorPct%")

    // Validación: mostrar conteo de errores por consola
    println("=== CONTEO DE ERRORES POR CÓDIGO ===")
    val errorCounts = parsedLogsRDD
      .filter { case (level, _) => level == "ERROR" }
      .map { case (_, msg) =>
        val code = msg.split("\\|").find(_.startsWith("Code:")).getOrElse("Code:Unknown")
        code.replace("Code:", "")
      }
      .countByValue()

    errorCounts.foreach { case (code, count) =>
      println(s"Código: $code -> Cantidad: $count")
    }
  }
}
