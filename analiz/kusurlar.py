import duckdb
c = duckdb.connect()
c.execute("""INSTALL httpfs; LOAD httpfs;
SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';""")
c.execute("CREATE VIEW ham AS SELECT * FROM read_json_auto('s3://ham/log/*/*', union_by_name=true)")

print("Toplam olay:"); print(c.sql("SELECT count(*) FROM ham"))

print("1) Carpik anahtar - en cok istek yapan 10 IP:")
print(c.sql("""SELECT ip, count(*) AS istek,
  round(100.0*count(*)/(SELECT count(*) FROM ham),2) AS yuzde
  FROM ham GROUP BY ip ORDER BY istek DESC LIMIT 10"""))

print("2) Tekrar eden olaylar:")
print(c.sql("SELECT (SELECT count(*) FROM ham) - (SELECT count(*) FROM (SELECT DISTINCT * FROM ham)) AS tekrar_sayisi"))
print(c.sql("SELECT *, count(*) AS kac_kez FROM ham GROUP BY ALL HAVING count(*) > 1 LIMIT 3"))

print("3) Kirli kayitlar (bos ya da eksik alan):")
print(c.sql("""SELECT
  count(*) FILTER (WHERE olay_zamani IS NULL) AS olay_zamani_bos,
  count(*) FILTER (WHERE ip IS NULL) AS ip_bos,
  count(*) FILTER (WHERE yol IS NULL) AS yol_bos,
  count(*) FILTER (WHERE durum IS NULL) AS durum_bos,
  count(*) FILTER (WHERE sure_ms IS NULL) AS sure_bos
  FROM ham"""))
print(c.sql("SELECT * FROM ham WHERE olay_zamani IS NULL OR ip IS NULL OR yol IS NULL OR durum IS NULL OR sure_ms IS NULL LIMIT 3"))