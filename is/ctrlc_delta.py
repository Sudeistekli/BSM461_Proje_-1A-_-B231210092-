from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("ctrlc-delta").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.range(0, 15000000).repartition(64).write.format("delta").mode("append").save("/kit/analiz/delta/ctrlc_test")
spark.stop()
