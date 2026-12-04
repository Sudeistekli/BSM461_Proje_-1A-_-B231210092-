import csv, os, time
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("adim6-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
hconf = spark._jsc.hadoopConfiguration()
fs_ham = spark._jvm.org.apache.hadoop.fs.Path("s3a://ham/satis/").getFileSystem(hconf)
def dir_stats(path_str, suffix=""):
    p = spark._jvm.org.apache.hadoop.fs.Path(path_str)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    cnt, total = 0, 0
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if suffix == "" or name.endswith(suffix):
            cnt += 1
            total += st.getLen()
    return cnt, total
t0 = time.time()
df_json = spark.read.json("s3a://ham/satis/")
c_json = df_json.count()
t_json_read = time.time() - t0
t0 = time.time()
q_json = df_json.filter(F.col("tur") == "satis").groupBy("urun_id").agg(F.sum(F.col("adet")*F.col("birim_fiyat")).alias("ciro")).count()
t_json_q = time.time() - t0
_, json_bytes = dir_stats("s3a://ham/satis/", ".jsonl")
df_parq = spark.read.parquet("s3a://islenmis/satis/")
t0 = time.time()
q_parq = df_parq.filter(F.col("tur") == "satis").groupBy("urun_id").agg(F.sum(F.col("adet")*F.col("birim_fiyat")).alias("ciro")).count()
t_parq_q = time.time() - t0
p_files, parq_bytes = dir_stats("s3a://islenmis/satis/", ".parquet")
avg_parq_kb = (parq_bytes / p_files / 1024.0) if p_files > 0 else 0.0
tekrar_sayisi = c_json - df_json.dropDuplicates().count()
bos_satir_herhangi = df_json.filter(
    F.col("adet").isNull() | F.col("birim_fiyat").isNull() |
    F.col("magaza_id").isNull() | F.col("olay_zamani").isNull() |
    F.col("siparis_id").isNull() | F.col("tur").isNull() | F.col("urun_id").isNull() |
    (F.trim(F.col("siparis_id")) == "") | (F.trim(F.col("tur")) == "")
).count()
hatali_deger = df_json.filter((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0)).count()
rows = [
    ("adim6", "json_bytes", json_bytes, "byte"),
    ("adim6", "parquet_snappy_bytes", parq_bytes, "byte"),
    ("adim6", "json_read_s", round(t_json_read, 2), "s"),
    ("adim6", "json_query_s", round(t_json_q, 2), "s"),
    ("adim6", "parquet_query_s", round(t_parq_q, 2), "s"),
    ("adim6", "parquet_file_count", p_files, "adet"),
    ("adim6", "parquet_avg_file_kb", round(avg_parq_kb, 2), "KB"),
    ("adim6", "tekrar_eden_olay", tekrar_sayisi, "satir"),
    ("adim6", "bos_veya_eksik_alanli_satir", bos_satir_herhangi, "satir"),
    ("adim6", "negatif_veya_sifir_adet_fiyat", hatali_deger, "satir"),
]
for codec in ["snappy", "zstd", "gzip"]:
    out_p = f"s3a://islenmis/_kodek_{codec}/"
    t0 = time.time()
    df_json.limit(300000).write.mode("overwrite").option("compression", codec).parquet(out_p)
    w_s = time.time() - t0
    t0 = time.time()
    _ = spark.read.parquet(out_p).select("urun_id", "adet", "birim_fiyat").count()
    r_s = time.time() - t0
    _, c_bytes = dir_stats(out_p, ".parquet")
    rows.append(("adim6", f"codec_{codec}_300k_bytes", c_bytes, "byte"))
    rows.append(("adim6", f"codec_{codec}_300k_write_s", round(w_s, 2), "s"))
    rows.append(("adim6", f"codec_{codec}_300k_read_s", round(r_s, 2), "s"))
os.makedirs("/opt/workspace/kanit", exist_ok=True)
csv_path = "/opt/workspace/kanit/olcumler.csv"
existing = []
if os.path.exists(csv_path):
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        existing = list(csv.reader(f))
if not existing:
    existing.append(["adim", "metrik", "deger", "birim"])
for r in rows:
    print(f"{r[1]}: {r[2]} {r[3]}")
    existing.append(list(r))
with open(csv_path, "w", encoding="utf-8", newline="") as f:
    csv.writer(f).writerows(existing)
spark.stop()
