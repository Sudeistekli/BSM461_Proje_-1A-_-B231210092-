import csv, glob, time
from pymongo import MongoClient

client = MongoClient("mongodb://mongo:27017/")
db = client["bsm461_servis"]
col = db["sehir_kategori_ozet"]
col.drop()

docs = []
for path in glob.glob("/kit/analiz/veri/sehir_kategori_ciro/part-*.csv"):
    with open(path, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            docs.append({
                "sehir": row["sehir"],
                "kategori": row["kategori"],
                "olay_sayisi": int(float(row["olay_sayisi"])),
                "toplam_adet": int(float(row["toplam_adet"])),
                "brut_ciro": float(row["brut_ciro"])
            })

if docs:
    col.insert_many(docs)
col.create_index([("sehir", 1), ("kategori", 1)])
col.create_index([("brut_ciro", -1)])

sureler_sorgu1 = []
for _ in range(20):
    t0 = time.perf_counter()
    list(col.find({"sehir": "Istanbul"}).sort("brut_ciro", -1).limit(10))
    sureler_sorgu1.append((time.perf_counter() - t0) * 1000.0)

sureler_sorgu2 = []
for _ in range(20):
    t0 = time.perf_counter()
    list(col.find({"brut_ciro": {"$gte": 1000000}}).sort("brut_ciro", -1))
    sureler_sorgu2.append((time.perf_counter() - t0) * 1000.0)

ort1 = round(sum(sureler_sorgu1) / len(sureler_sorgu1), 3)
ort2 = round(sum(sureler_sorgu2) / len(sureler_sorgu2), 3)
print(f"doc_sayisi={col.count_documents({})} sorgu1_ort_ms={ort1} sorgu2_ort_ms={ort2}")

with open("/kit/kanit/olcumler.csv", "a", encoding="utf-8", newline="") as f:
    w = csv.writer(f)
    w.writerow(["adim9", "mongo_sorgu_sehir_ort_ms", ort1, "ms"])
    w.writerow(["adim9", "mongo_sorgu_ciro_ort_ms", ort2, "ms"])
