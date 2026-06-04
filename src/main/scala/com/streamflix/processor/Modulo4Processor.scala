package com.streamflix.processor

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Modulo4Processor {
  def run(spark: SparkSession): Unit = {

    import spark.implicits._

    // Dataset simulado con timestamps
    // User:999 tiene tiempos negativos (error de reloj)
    val logsData = Seq(
      (1, "2023-10-01 10:00:00", 1),
      (1, "2023-10-01 10:15:00", 2),
      (1, "2023-10-01 10:30:00", 3),
      (1, "2023-10-01 10:45:00", 4),
      (2, "2023-10-01 11:00:00", 5),
      (2, "2023-10-01 13:00:00", 6),
      (2, "2023-10-01 13:15:00", 7),
      (3, "2023-10-01 09:00:00", 8),
      (3, "2023-10-01 09:10:00", 9),
      (3, "2023-10-01 09:20:00", 10),
      (3, "2023-10-01 09:30:00", 11),
      (3, "2023-10-01 09:40:00", 12),
      (999, "2023-10-01 10:00:00", 13),
      (999, "2023-10-01 09:50:00", 14), // tiempo negativo
      (999, "2023-10-01 09:40:00", 15)  // tiempo negativo
    )

    val logsDF = logsData.toDF("user_id", "timestamp", "movie_id")
      .withColumn("timestamp", to_timestamp(col("timestamp")))

    // Filtramos User:999 antes de calcular porque tiene tiempos negativos
    // Si no lo filtramos la diferencia sería negativa y rompería la lógica
    val cleanLogsDF = logsDF.filter(col("user_id") =!= 999)

    // Definimos la ventana: agrupamos por usuario y ordenamos por timestamp
    val windowSpec = Window.partitionBy("user_id").orderBy("timestamp")

    // Calculamos el timestamp de la reproducción anterior con lag
    val lagDF = cleanLogsDF
      .withColumn("prev_timestamp", lag("timestamp", 1).over(windowSpec))

    // Calculamos la diferencia en minutos entre reproducciones
    val diffDF = lagDF
      .withColumn("diff_minutos",
        (unix_timestamp(col("timestamp")) - unix_timestamp(col("prev_timestamp"))) / 60
      )

    // Marcamos como binge si la diferencia es menor de 20 minutos
    val bingeDF = diffDF
      .withColumn("is_binge", col("diff_minutos") < 20)

    // Top 10 Binge Watchers: contamos cuántas veces cada usuario está en binge
    val topBingeDF = bingeDF
      .filter(col("is_binge") === true)
      .groupBy("user_id")
      .count()
      .orderBy(col("count").desc)
      .limit(10)

    println("=== DETALLE DE REPRODUCCIONES ===")
    bingeDF.show(truncate = false)

    println("=== TOP 10 BINGE WATCHERS ===")
    topBingeDF.show()

    println("=== USER 999 - TIEMPOS NEGATIVOS ===")
    lagDF.filter(col("user_id") === 999).show(truncate = false)
  }
}