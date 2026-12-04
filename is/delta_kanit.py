from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-kanit").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

delta_path = "/kit/analiz/delta/sehir_kategori_ozet"
df = spark.read.option("header",True).csv("/kit/analiz/veri/sehir_kategori_ciro")
df.write.format("delta").mode("overwrite").save(delta_path)
df.limit(5).write.format("delta").mode("append").save(delta_path)

dt = DeltaTable.forPath(spark, delta_path)
rows = dt.history().select("version","timestamp","operation","operationMetrics").collect()
hist_lines = [f"v={r.version} / ts={r.timestamp} / op={r.operation} / metrics={r.operationMetrics}" for r in rows]

v0 = spark.read.format("delta").option("versionAsOf", 0).load(delta_path).count()
v1 = spark.read.format("delta").option("versionAsOf", 1).load(delta_path).count()
v_son = spark.read.format("delta").load(delta_path).count()

rapor = "=== DESCRIBE HISTORY ===\n" + "\n".join(hist_lines) + f"\n\n=== VERSION AS OF ===\nversion=0 satir={v0}\nversion=1 satir={v1}\nguncel satir={v_son}\n"
open("/kit/kanit/delta-history.txt","w",encoding="utf-8").write(rapor)
print(rapor)
spark.stop()
