"""Spark Structured Streaming: HDFS (JSON dari consumer_to_hdfs.py) -> hasil/*.csv

Alur: baca stream -> bersihkan & dedup -> gabung -> agregasi -> tren -> threshold.
"""
import csv
import json
import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

INPUT = os.getenv("INPUT_DIR", "hdfs://namenode:9000/data")
OUTPUT = os.getenv("OUTPUT_DIR", "hasil")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "hdfs://namenode:9000/checkpoints/cuaca_udara_v2")
THRESHOLDS = os.getenv("THRESHOLDS_FILE", "thresholds.json")
# Producer mengirim waktu UTC. Ubah ke 0 kalau producer sudah pakai &timezone=Asia/Jakarta
OFFSET_JAM = int(os.getenv("OFFSET_JAM", "7"))

CUACA = ["suhu", "kelembapan", "kecepatan_angin"]
UDARA = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "ozone", "us_aqi"]
SEMUA = CUACA + UDARA
WAJIB = {"cuaca": CUACA, "udara": ["pm2_5", "pm10", "us_aqi"]}
RENTANG = {"suhu": (-10, 50), "kelembapan": (0, 100), "kecepatan_angin": (0, 200),
           "pm2_5": (0, 1000), "pm10": (0, 1000), "us_aqi": (0, 500)}


def buat_spark():
    return (SparkSession.builder.appName("CuacaUdaraStreaming")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.ansi.enabled", "false")  # data rusak jadi null, bukan error
            .getOrCreate())


# ---------- 1. Baca stream ----------
def baca_stream(spark, folder, jenis, kolom):
    skema = StructType(
        [StructField("lokasi", StringType()), StructField("waktu", StringType())]
        + [StructField(c, DoubleType()) for c in kolom])
    df = spark.readStream.schema(skema).json(f"{INPUT}/{folder}")
    return df.select(
        F.lit(jenis).alias("jenis"), "lokasi", "waktu",
        *[(F.col(c) if c in kolom else F.lit(None).cast("double")).alias(c) for c in SEMUA])


# ---------- 2. Bersihkan ----------
def bersihkan(df):
    df = df.withColumn("waktu", F.to_timestamp("waktu", "yyyy-MM-dd'T'HH:mm"))
    df = df.filter(F.col("lokasi").isNotNull() & F.col("waktu").isNotNull())
    for jenis, kolom in WAJIB.items():
        for c in kolom:
            lo, hi = RENTANG[c]
            valid = F.coalesce(F.col(c).between(lo, hi), F.lit(False))
            df = df.filter((F.col("jenis") != jenis) | valid)
    return df.withColumn("waktu", F.col("waktu") + F.expr(f"INTERVAL {OFFSET_JAM} HOURS"))


def dedup(df):
    """Satu baris per (jenis, lokasi, waktu). Berlaku untuk batch maupun stream."""
    return df.groupBy("jenis", "lokasi", "waktu").agg(*[F.max(c).alias(c) for c in SEMUA])


# ---------- 3. Gabung per lokasi dan jam ----------
def per_jam(df, jenis, kolom, nama_jumlah):
    return (df.filter(F.col("jenis") == jenis)
            .groupBy("lokasi", F.date_trunc("hour", "waktu").alias("jam"))
            .agg(*[F.round(F.avg(c), 2).alias(c) for c in kolom],
                 F.count(F.lit(1)).alias(nama_jumlah)))


def gabungkan(data):
    cuaca = per_jam(data, "cuaca", CUACA, "jumlah_data_cuaca")
    udara = per_jam(data, "udara", UDARA, "jumlah_data_udara")
    # full join: jam yang hanya punya salah satu sumber tetap terlihat
    g = cuaca.join(udara, ["lokasi", "jam"], "full")
    return g.withColumn("lengkap", F.col("jumlah_data_cuaca").isNotNull()
                        & F.col("jumlah_data_udara").isNotNull())


# ---------- 4. Threshold ----------
def cari_peringatan(data, batas):
    hasil = None
    for param, aturan in batas.items():
        bagian = data.filter(F.col(param) >= F.lit(float(aturan["batas"]))).select(
            "lokasi", "waktu", F.col("jenis").alias("sumber"),
            F.lit(param).alias("parameter"), F.col(param).alias("nilai"),
            F.lit(float(aturan["batas"])).alias("batas"),
            F.lit(aturan["label"]).alias("keterangan"))
        hasil = bagian if hasil is None else hasil.unionByName(bagian)
    return hasil


# ---------- 5. Ringkasan harian ----------
def kategori_aqi(c):
    return (F.when(c.isNull(), None).when(c <= 50, "Baik").when(c <= 100, "Sedang")
            .when(c <= 150, "Tidak sehat (kelompok sensitif)").when(c <= 200, "Tidak sehat")
            .when(c <= 300, "Sangat tidak sehat").otherwise("Berbahaya"))


def ringkasan_harian(data, peringatan):
    kunci = ["lokasi", "tanggal"]
    ukur = []
    for c in CUACA + ["pm2_5", "pm10", "us_aqi"]:
        ukur += [F.round(F.avg(c), 2).alias(f"{c}_rata"),
                 F.min(c).alias(f"{c}_min"), F.max(c).alias(f"{c}_maks")]
    harian = data.withColumn("tanggal", F.to_date("waktu")).groupBy(kunci).agg(*ukur)
    jumlah = (peringatan.withColumn("tanggal", F.to_date("waktu"))
              .groupBy(kunci).agg(F.count(F.lit(1)).alias("jumlah_peringatan")))
    harian = harian.join(jumlah, kunci, "left").fillna(0, ["jumlah_peringatan"])
    return (harian.withColumn("kategori_aqi_terburuk", kategori_aqi(F.col("us_aqi_maks")))
            .withColumn("kondisi", F.when(F.col("jumlah_peringatan") > 0, "Perlu perhatian")
                        .otherwise("Normal")))


# ---------- 6. Tren dan pola ----------
def tren(gabungan):
    urut = Window.partitionBy("lokasi").orderBy("jam")
    tiga_jam = (Window.partitionBy("lokasi").orderBy(F.unix_timestamp("jam"))
                .rangeBetween(-2 * 3600, 0))
    # selisih hanya dihitung kalau jam sebelumnya benar-benar ada (tidak melompati celah)
    berurutan = (F.unix_timestamp("jam") - F.unix_timestamp(F.lag("jam").over(urut))) == 3600
    hasil = gabungan.select("lokasi", "jam", "suhu", "pm2_5")
    for c, toleransi in (("suhu", 0.5), ("pm2_5", 2.0)):
        selisih = F.when(berurutan, F.round(F.col(c) - F.lag(c).over(urut), 2))
        hasil = (hasil.withColumn(f"{c}_selisih", selisih)
                 .withColumn(f"{c}_rata_3jam", F.round(F.avg(c).over(tiga_jam), 2))
                 .withColumn(f"{c}_tren", F.when(F.col(f"{c}_selisih").isNull(), None)
                             .when(F.col(f"{c}_selisih") > toleransi, "Naik")
                             .when(F.col(f"{c}_selisih") < -toleransi, "Turun")
                             .otherwise("Stabil")))
    return hasil


def pola_jam(gabungan):
    """Rata-rata per jam dalam sehari (0-23)."""
    return (gabungan.groupBy("lokasi", F.hour("jam").alias("jam_ke"))
            .agg(*[F.round(F.avg(c), 2).alias(c) for c in CUACA + ["pm2_5", "us_aqi"]],
                 F.count(F.lit(1)).alias("jumlah_sampel")))


def korelasi(gabungan):
    pasangan = [("suhu", "pm2_5"), ("kelembapan", "pm2_5"), ("kecepatan_angin", "pm2_5")]
    hasil = None
    for x, y in pasangan:
        bagian = (gabungan.filter(F.col(x).isNotNull() & F.col(y).isNotNull())
                  .groupBy("lokasi")
                  .agg(F.round(F.corr(x, y), 3).alias("korelasi"),
                       F.count(F.lit(1)).alias("jumlah_jam"))
                  .select("lokasi", F.lit(x).alias("variabel_1"), F.lit(y).alias("variabel_2"),
                          "korelasi", "jumlah_jam"))
        hasil = bagian if hasil is None else hasil.unionByName(bagian)
    return hasil


def olah(data, batas):
    """Semua tabel hasil dari data yang sudah bersih dan unik."""
    gabungan = gabungkan(data)
    peringatan = cari_peringatan(data, batas)
    return {
        "cuaca": (data.filter("jenis = 'cuaca'").select("lokasi", "waktu", *CUACA), ["waktu"]),
        "udara": (data.filter("jenis = 'udara'").select("lokasi", "waktu", *UDARA), ["waktu"]),
        "gabungan": (gabungan, ["jam"]),
        "ringkasan_harian": (ringkasan_harian(data, peringatan), ["tanggal"]),
        "tren": (tren(gabungan), ["jam"]),
        "pola_jam": (pola_jam(gabungan), ["jam_ke"]),
        "korelasi": (korelasi(gabungan), ["variabel_1"]),
        "peringatan": (peringatan, ["waktu", "parameter"]),
    }


# ---------- Tulis hasil ----------
def tulis_csv(df, urutan, nama):
    kolom = df.columns
    # waktu dijadikan string di Spark supaya tidak digeser zona waktu komputer
    baris = df.orderBy("lokasi", *urutan).select(
        *[F.col(c).cast("string").alias(c) for c in kolom]).collect()
    sementara = os.path.join(OUTPUT, f".{nama}.tmp")
    with open(sementara, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(kolom)
        w.writerows(baris)
    os.replace(sementara, os.path.join(OUTPUT, f"{nama}.csv"))


def proses_batch(data, batch_id):
    with open(THRESHOLDS, encoding="utf-8") as f:
        batas = json.load(f)
    data = data.persist()
    os.makedirs(OUTPUT, exist_ok=True)
    for nama, (df, urutan) in olah(data, batas).items():
        tulis_csv(df, urutan, nama)
    print(f"[batch {batch_id}] {data.count()} data unik diproses -> {OUTPUT}/", flush=True)
    data.unpersist()


def main():
    spark = buat_spark()
    spark.sparkContext.setLogLevel("WARN")
    aliran = baca_stream(spark, "cuaca", "cuaca", CUACA).unionByName(
        baca_stream(spark, "udara", "udara", UDARA))
    penulis = (dedup(bersihkan(aliran)).writeStream
               .outputMode("complete")  # tiap batch berisi seluruh data unik
               .foreachBatch(proses_batch)
               .option("checkpointLocation", CHECKPOINT))
    if "--once" in sys.argv:  # proses yang ada lalu berhenti (untuk uji coba)
        penulis.trigger(availableNow=True).start().awaitTermination()
    else:
        penulis.trigger(processingTime="1 minute").start().awaitTermination()


if __name__ == "__main__":
    main()

