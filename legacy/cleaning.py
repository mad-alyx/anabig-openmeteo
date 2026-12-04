import json
import os
import pandas as pd
from hdfs import InsecureClient

client = InsecureClient("http://localhost:9870", user="root")
os.makedirs("clean", exist_ok=True)

UTC_KE_WIB = True   # ubah ke False kalau producer sudah pakai &timezone=Asia/Jakarta

def baca_folder(path):
    rows = []
    for nama in client.list(path):
        with client.read(f"{path}/{nama}", encoding="utf-8") as r:
            rows.append(json.load(r))
    return pd.DataFrame(rows)

def bersihkan(df, kolom_angka, batas):
    print("Data mentah   :", len(df))
    df["waktu"] = pd.to_datetime(df["waktu"], errors="coerce")
    for c in kolom_angka:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    df = df.dropna(subset=["waktu"] + kolom_angka)
    df = df.drop_duplicates(subset=["lokasi", "waktu"], keep="last")
    print("Setelah dedup :", len(df))

    for c, (lo, hi) in batas.items():
        df = df[df[c].between(lo, hi)]

    if UTC_KE_WIB:
        df["waktu"] = df["waktu"] + pd.Timedelta(hours=7)

    df = df.sort_values("waktu").reset_index(drop=True)
    df["tanggal"] = df["waktu"].dt.date
    df["jam"] = df["waktu"].dt.strftime("%H:%M")
    print("Data bersih   :", len(df))
    return df

# ---- CUACA ----
print("\n== CUACA ==")
cuaca = bersihkan(
    baca_folder("/data/cuaca"),
    ["suhu", "kelembapan", "kecepatan_angin"],
    {"suhu": (-10, 50), "kelembapan": (0, 100), "kecepatan_angin": (0, 200)},
)
cuaca["selisih_suhu"] = cuaca["suhu"].diff()
cuaca["selisih_kelembapan"] = cuaca["kelembapan"].diff()
cuaca["selisih_angin"] = cuaca["kecepatan_angin"].diff()
cuaca.to_csv("clean/clean_cuaca.csv", index=False)

# ---- KUALITAS UDARA ----
print("\n== KUALITAS UDARA ==")
udara = bersihkan(
    baca_folder("/data/kualitas_udara"),
    ["pm2_5", "pm10", "us_aqi"],
    {"pm2_5": (0, 1000), "pm10": (0, 1000), "us_aqi": (0, 500)},
)
udara.to_csv("clean/clean_udara.csv", index=False)

print("\nSelesai. Cek folder clean/")