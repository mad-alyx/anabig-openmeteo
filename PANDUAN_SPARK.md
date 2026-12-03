# Menjalankan Spark (bagian Nadya)

Alur: Open-Meteo -> Kafka -> consumer_to_hdfs.py -> HDFS -> **Spark Streaming** -> hasil/*.csv -> dashboard

## Pasang
Salin isi zip ke folder proyek (timpa dashboard.py, docker-compose.yml, .gitignore).
Pastikan hadoop.env ada di folder itu.

## Jalankan (dari folder proyek)
1. Kafka seperti biasa
2. `docker compose up -d`   (pertama kali mengunduh image Spark, agak lama)
3. `python producer_gabungan.py`
4. `python consumer_to_hdfs.py`
5. `docker logs -f spark`   tunggu baris `[batch 0] ... data unik diproses`
6. `streamlit run dashboard.py`

## Uji
`docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit /app/tests/test_spark.py`

Harus berakhir dengan `OK` (5 uji).

## Catatan
- Batas peringatan ada di thresholds.json. Suhu, angin, kelembapan memakai nilai dashboard lama.
  Batas PM2.5, PM10, AQI adalah usulan; cocokkan dengan project charter.
- cleaning.py tidak dipakai dashboard lagi (Pandas diganti Spark untuk pengolahan).
- Kalau producer diubah memakai &timezone=Asia/Jakarta, tambahkan OFFSET_JAM=0 di service spark.

## Titipan untuk Ale (consumer_to_hdfs.py)
Spark mengenali file dari namanya. Selama nama file masih mulai dari 1 setiap restart,
file yang ditimpa **tidak akan dibaca Spark**. Usulan perbaikan (belum diuji):

Di KafkaConsumer, tambahkan `group_id='simpan-hdfs'` dan ubah `enable_auto_commit=False`.
Lalu ganti isi loop `for message in consumer:` menjadi:

```python
data = message.value
if message.topic == 'data-cuaca':
    folder, awalan = '/data/cuaca', 'cuaca'
else:
    folder, awalan = '/data/kualitas_udara', 'kualitas_udara'

# nama dari waktu data: data sama = nama sama, data baru tidak menimpa data lama
path = f"{folder}/{awalan}_{data['waktu'].replace(':', '')}.json"
if hdfs_client.status(path, strict=False) is None:
    with hdfs_client.write(path, encoding='utf-8') as writer:
        json.dump(data, writer)
    print("Disimpan:", path)
consumer.commit()  # offset dicatat setelah data aman
```

Uji consumer mati: matikan consumer, biarkan producer jalan lebih dari 15 menit
(sampai ada data cuaca baru), nyalakan lagi, lalu cek file untuk jam tersebut muncul.
