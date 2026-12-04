from pyspark.sql import SparkSession
sp=SparkSession.builder.appName("boyut").getOrCreate()
sp.sparkContext.setLogLevel("WARN")
for p in ["s3a://ham/boyut/satis/urunler.csv", "s3a://ham/boyut/satis/magazalar.csv"]:
    print("=== "+p)
    df=sp.read.option("header",True).option("inferSchema",True).csv(p)
    df.printSchema()
    df.show(3, truncate=False)
sp.stop()
