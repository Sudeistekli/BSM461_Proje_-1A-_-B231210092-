from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("ctrlc-parquet").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.range(0, 15000000).repartition(64).write.mode("append").parquet("/kit/analiz/veri/ctrlc_parquet_test")
spark.stop()
