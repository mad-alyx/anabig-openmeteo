import json
import hashlib
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STATE = ROOT / "runtime"
BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
HDFS_URL = os.getenv("HDFS_URL", "http://localhost:9870")
HDFS_USER = os.getenv("HDFS_USER", "root")

TOPICS = {
    "data-cuaca": "/data/cuaca",
    "data-kualitas-udara": "/data/udara"
}
WEATHER = ["suhu", "kelembapan", "kecepatan_angin"]
AIR = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "ozone", "us_aqi"]

# Ambang batas proyek, bukan peringatan resmi BMKG
LIMITS = {"suhu": 34, "kecepatan_angin": 30, "kelembapan": 95}


def canonical(data):
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def fingerprint(data):
    return hashlib.sha256(canonical(data).encode("utf-8")).hexdigest()


# Simpan dulu ke file sementara agar file utama tetap utuh
# Jalankan satu producer dan satu Spark untuk setiap folder runtime.
def atomic_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    with open(temp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, allow_nan=False)
    os.replace(temp, path)


# Sumber: https://www.airnow.gov/aqi/aqi-basics/
def kategori_aqi(aqi):
    if aqi is None or not 0 <= aqi <= 500:
        return "Data tidak valid"
    if aqi <= 50:
        return "Baik"
    elif aqi <= 100:
        return "Sedang"
    elif aqi <= 150:
        return "Tidak sehat bagi kelompok sensitif"
    elif aqi <= 200:
        return "Tidak sehat"
    elif aqi <= 300:
        return "Sangat tidak sehat"
    else:
        return "Berbahaya"


def status_cuaca(data):
    for k in LIMITS:
        if data.get(k) is None:
            return "Data tidak lengkap"
    for k in LIMITS:
        if data[k] >= LIMITS[k]:
            return "Melebihi ambang batas proyek"
    return "Dalam ambang batas proyek"
