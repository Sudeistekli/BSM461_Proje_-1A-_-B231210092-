import subprocess, time
js = "db.getSiblingDB('bsm461_servis').sehir_kategori_ozet.find({brut_ciro: {$gte: 1000000}}).sort({brut_ciro: -1}).toArray().length"
sureler = []
for _ in range(10):
    t0 = time.perf_counter()
    r = subprocess.run(["docker", "compose", "exec", "-T", "mongo", "mongosh", "--quiet", "--eval", js], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr)
    sureler.append((time.perf_counter() - t0) * 1000.0)
ort = round(sum(sureler) / len(sureler), 3)
print("mongo_sorgu_ort_ms=", ort)
with open("kanit/olcumler.csv", "a", encoding="utf-8", newline="") as f:
    f.write(f"adim9,mongo_sorgu_ort_ms,{ort},ms\n")
