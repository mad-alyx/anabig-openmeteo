from kafka import KafkaProducer
import requests
import json
import time
import math
from datetime import datetime
from common import BROKER, STATE, fingerprint, atomic_json, kategori_aqi

LOKASI = "Pontianak, Kalimantan Barat"
LATITUDE = -0.0263
LONGITUDE = 109.3425

url_weather = f"https://api.open-meteo.com/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&timezone=GMT&current=temperature_2m,relative_humidity_2m,wind_speed_10m"
url_airquality = f"https://air-quality-api.open-meteo.com/v1/air-quality?latitude={LATITUDE}&longitude={LONGITUDE}&timezone=GMT&current=pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,ozone,us_aqi"

file_terakhir = STATE / "producer_state.json"
data_terakhir = {}

# Simpan penanda supaya restart tidak langsung mengirim data identik
if file_terakhir.exists():
    with open(file_terakhir, encoding="utf-8") as f:
        data_terakhir = json.load(f)


def ambil_data(url):
    response = requests.get(url, timeout=20)
    response.raise_for_status()
    return response.json()["current"]


def kirim_data(producer, topic, pesan):
    # Cek data angka sebelum mengirim
    for k, nilai in pesan.items():
        if k not in ["lokasi", "waktu"]:
            if isinstance(nilai, bool) or not isinstance(nilai, (int, float)) or not math.isfinite(nilai):
                raise ValueError(f"{k} kosong atau tidak valid")

    pesan["waktu"] = datetime.fromisoformat(pesan["waktu"]).strftime("%Y-%m-%dT%H:%M")
    kode = fingerprint(pesan)
    if data_terakhir.get(topic) == kode:
        print(topic, ": data masih sama")
        return

    # Tunggu konfirmasi Kafka sebelum menyimpan penanda
    producer.send(topic, key=LOKASI, value=pesan).get(timeout=35)
    data_baru = dict(data_terakhir)
    data_baru[topic] = kode
    atomic_json(file_terakhir, data_baru)
    data_terakhir.update(data_baru)
    print(topic, ":", pesan)


def main():
    producer = KafkaProducer(
        bootstrap_servers=BROKER,
        acks="all",
        retries=5,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    try:
        while True:
            print("\n", datetime.now().strftime("%H:%M:%S"), LOKASI)

            # Ambil data cuaca
            try:
                data_cuaca = ambil_data(url_weather)
                pesan_cuaca = {
                    "lokasi": LOKASI,
                    "suhu": data_cuaca["temperature_2m"],
                    "kelembapan": data_cuaca["relative_humidity_2m"],
                    "kecepatan_angin": data_cuaca["wind_speed_10m"],
                    "waktu": data_cuaca["time"]
                }
                kirim_data(producer, "data-cuaca", pesan_cuaca)
            except Exception as e:
                print("Data cuaca gagal:", e)

            # Ambil data kualitas udara
            try:
                data_udara = ambil_data(url_airquality)
                pesan_udara = {
                    "lokasi": LOKASI,
                    "pm2_5": data_udara["pm2_5"],
                    "pm10": data_udara["pm10"],
                    "carbon_monoxide": data_udara["carbon_monoxide"],
                    "nitrogen_dioxide": data_udara["nitrogen_dioxide"],
                    "ozone": data_udara["ozone"],
                    "us_aqi": data_udara["us_aqi"],
                    "waktu": data_udara["time"]
                }
                kirim_data(producer, "data-kualitas-udara", pesan_udara)
                print("US AQI:", kategori_aqi(pesan_udara["us_aqi"]))
            except Exception as e:
                print("Data udara gagal:", e)

            time.sleep(60)
    except KeyboardInterrupt:
        print("Producer dihentikan")
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
