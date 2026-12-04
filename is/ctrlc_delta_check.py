from pyspark.sql import SparkSession
from delta.tables import DeltaTable
spark = SparkSession.builder.appName("ctrlc-delta-check").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
p = "/kit/analiz/delta/ctrlc_test"
print("delta_satir_sayisi=", spark.read.format("delta").load(p).count())
for r in DeltaTable.forPath(spark, p).history().select("version","operation").collect():
    print("history:", r.version, r.operation)
spark.stop()
