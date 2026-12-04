from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("satis-kesif").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.json("s3a://ham/satis/")
df.printSchema()
df.show(3, truncate=False)
toplam = df.count()
benzersiz = df.dropDuplicates().count()
print(f"toplam satir: {toplam:,}")
print(f"tekrar eden satir farki: {toplam - benzersiz:,}")
for c in df.columns:
    bos = df.filter(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")).count()
    if bos > 0:
        print(f"bos/null [{c}]: {bos:,}")
spark.stop()
