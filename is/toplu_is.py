import argparse, csv, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument('--sablon', default='satis', choices=['log', 'satis', 'iot', 'haber'])
ap.add_argument('--mod', default='sonrasi', choices=['oncesi', 'sonrasi'])
a = ap.parse_args()

b = SparkSession.builder.appName(f'toplu-{a.sablon}-{a.mod}')
if a.mod == 'oncesi':
    b = b.config('spark.sql.shuffle.partitions', '200').config('spark.sql.autoBroadcastJoinThreshold', '-1')
else:
    b = b.config('spark.sql.shuffle.partitions', '8').config('spark.sql.autoBroadcastJoinThreshold', str(10 * 1024 * 1024))

spark = b.getOrCreate()
spark.sparkContext.setLogLevel('WARN')

ham = spark.read.json(f's3a://ham/{a.sablon}/')
ham = ham.withColumn('olay_zamani', F.to_timestamp('olay_zamani')).withColumn('tarih', F.to_date('olay_zamani')).withColumn('saat', F.hour('olay_zamani'))

temiz = (
    ham.dropDuplicates()
    .dropna(subset=['olay_zamani', 'tarih', 'saat', 'siparis_id', 'urun_id', 'magaza_id', 'tur', 'adet', 'birim_fiyat'])
    .filter((F.trim(F.col('siparis_id')) != '') & (F.trim(F.col('tur')) != ''))
)

urunler = spark.read.option('header', True).option('inferSchema', True).csv('s3a://ham/boyut/satis/urunler.csv')
magazalar = spark.read.option('header', True).option('inferSchema', True).csv('s3a://ham/boyut/satis/magazalar.csv')

if a.mod == 'sonrasi':
    birlesik = temiz.join(F.broadcast(urunler), 'urun_id', 'left').join(F.broadcast(magazalar), 'magaza_id', 'left')
else:
    birlesik = temiz.join(urunler, 'urun_id', 'left').join(magazalar, 'magaza_id', 'left')

sorgu1 = (
    birlesik.filter(F.col('tur') == 'satis')
    .groupBy('sehir', 'kategori')
    .agg(F.count('*').alias('olay_sayisi'), F.sum('adet').alias('toplam_adet'), F.round(F.sum(F.col('adet') * F.col('birim_fiyat')), 2).alias('brut_ciro'))
    .orderBy(F.desc('brut_ciro'))
)

if a.mod == 'oncesi':
    mode_obj = spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString('formatted')
    plan_str = sorgu1._jdf.queryExecution().explainString(mode_obj)
    open('/kit/kanit/explain-1.txt', 'w', encoding='utf-8').write(plan_str)

sorgu2 = (
    birlesik.groupBy('saat', 'tur')
    .agg(F.count('*').alias('istek_sayisi'), F.sum('adet').alias('toplam_adet'), F.round(F.sum(F.col('adet') * F.col('birim_fiyat')), 2).alias('brut_ciro'))
    .orderBy('saat', 'tur')
)

t0 = time.time()
c1 = sorgu1.count()
c2 = sorgu2.count()
sure = round(time.time() - t0, 3)
print(f'mod={a.mod} sorgu1_satir={c1} sorgu2_satir={c2} sure={sure} s')

if a.mod == 'sonrasi':
    sorgu2.coalesce(1).write.mode('overwrite').option('header', True).csv('/kit/analiz/veri/saatlik_satis')

with open('/kit/kanit/olcumler.csv', 'a', encoding='utf-8', newline='') as f:
    csv.writer(f).writerow(['adim8', f'toplu_is_{a.mod}_s', sure, 's'])

spark.stop()
