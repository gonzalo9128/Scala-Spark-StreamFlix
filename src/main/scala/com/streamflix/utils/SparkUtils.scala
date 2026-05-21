package com.streamflix.utils

import org.apache.spark.sql.SparkSession

object SparkUtils {
  def createSession(): SparkSession = {
    System.setProperty("hadoop.home.dir", "C:\\hadoop")

    SparkSession.builder()
      .appName("StreamFlixAnalytics")
      .master("local[*]")
      .getOrCreate()
  }
}