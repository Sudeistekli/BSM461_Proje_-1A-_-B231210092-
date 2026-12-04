import io, contextlib
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("plan").config("spark.sql.shuffle.partitions","200").config("spark.sql.autoBroadcastJoinThreshold","-1").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
ham = spark.read.json("s3a://ham/satis/").withColumn("olay_zamani", F.to_timestamp("olay_zamani")).withColumn("tarih", F.to_date("olay_zamani")).withColumn("saat", F.hour("olay_zamani"))
temiz = ham.dropDuplicates().dropna(subset=["olay_zamani","tarih","saat","siparis_id","urun_id","magaza_id","tur","adet","birim_fiyat"]).filter((F.trim(F.col("siparis_id")) != "") & (F.trim(F.col("tur")) != ""))
urunler = spark.read.option("header",True).option("inferSchema",True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header",True).option("inferSchema",True).csv("s3a://ham/boyut/satis/magazalar.csv")
birlesik = temiz.join(urunler, "urun_id", "left").join(magazalar, "magaza_id", "left")
sorgu1 = birlesik.filter(F.col("tur") == "satis").groupBy("sehir","kategori").agg(F.count("*").alias("olay_sayisi"), F.sum("adet").alias("toplam_adet"), F.round(F.sum(F.col("adet")*F.col("birim_fiyat")),2).alias("brut_ciro")).orderBy(F.desc("brut_ciro"))
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    sorgu1.explain(mode="formatted")
open("/kit/kanit/explain-1.txt","w",encoding="utf-8").write(buf.getvalue())
spark.stop()
print("PLAN_TAMAM")
