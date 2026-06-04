package com.streamflix.utils

import org.apache.spark.sql.SparkSession

object SparkUtils {
  def createSession(): SparkSession = {

    System.setProperty("hadoop.home.dir", "C:\\hadoop")

    val spark = SparkSession.builder()
      .appName("StreamFlixAnalytics")
      .master("local[*]")
      .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
      .config("spark.sql.warehouse.dir", "C:/tmp/spark-warehouse")
      .getOrCreate()

    spark.sparkContext.hadoopConfiguration.set(
      "fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem"
    )
    spark.sparkContext.hadoopConfiguration.set(
      "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"
    )
    spark.sparkContext.hadoopConfiguration.set(
      "dfs.permissions", "false"
    )
    spark.sparkContext.hadoopConfiguration.set(
      "fs.file.impl", "com.streamflix.utils.WinLocalFileSystem"
    )
    spark.sparkContext.hadoopConfiguration.set(
      "fs.file.impl.disable.cache", "true"
    )
    spark
  }
}