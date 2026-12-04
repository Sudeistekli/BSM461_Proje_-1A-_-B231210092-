import time
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName('adim7-olcum').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
df = spark.read.parquet('s3a://islenmis/satis/').filter(F.col('urun_id').isNotNull())
toplam = df.count()
for c in ['urun_id', 'magaza_id', 'tur', 'tarih']:
    top_cnt = df.groupBy(c).count().orderBy(F.desc('count')).first()['count']
    pay = 100.0 * top_cnt / toplam
    ratio = df.repartition(8, c).withColumn('pid', F.spark_partition_id()).groupBy('pid').count().agg(F.max('count') / F.avg('count')).first()[0]
    print(f'aday_{c}_en_buyuk_pay_pct: {pay:.2f} %')
    print(f'aday_{c}_8parca_max_avg: {ratio:.2f} x')
t0 = time.time()
df.groupBy('urun_id').agg(F.sum(F.col('adet') * F.col('birim_fiyat')).alias('ciro')).count()
print(f'tuz_oncesi_s: {time.time() - t0:.2f} s')
salted = df.withColumn('tuz', (F.rand(seed=42) * 8).cast('int'))
t0 = time.time()
partial = salted.groupBy('urun_id', 'tuz').agg(F.sum(F.col('adet') * F.col('birim_fiyat')).alias('p_ciro'))
partial.groupBy('urun_id').agg(F.sum('p_ciro').alias('ciro')).count()
print(f'tuz_sonrasi_s: {time.time() - t0:.2f} s')
salted_ratio = salted.repartition(8, 'urun_id', 'tuz').withColumn('pid', F.spark_partition_id()).groupBy('pid').count().agg(F.max('count') / F.avg('count')).first()[0]
print(f'tuz_sonrasi_8parca_max_avg: {salted_ratio:.2f} x')
spark.stop()
