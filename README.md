# Real-Time Environmental Monitoring Berbasis Big Data

Sistem monitoring cuaca dan kualitas udara secara near-real-time di Kota Pontianak menggunakan Open-Meteo API, Apache Kafka, Hadoop HDFS, Apache Spark Structured Streaming, dan Streamlit.

Proyek akhir mata kuliah Analisis Big Data, Program Studi Sistem Informasi, Fakultas Matematika dan Ilmu Pengetahuan Alam, Universitas Tanjungpura, 2026.

## Anggota Kelompok 8

| Nama | NIM |
|---|---|
| Nayla Zakiyah Andani | H1101241002 |
| Nadya Aulia Tiarani | H1101241030 |
| Raden Aliyah Panji Anom | H1101241064 |

**Dosen Pengampu:** Dian Prawira, S.T., M.Eng.

## Pembagian Tugas

### Nayla Zakiyah Andani

- Integrasi dan pengujian antarkomponen sistem.
- Penyempurnaan producer dan validasi data.
- Penanganan pengiriman payload yang sama secara berulang.
- Pemeriksaan kualitas data mentah.
- Evaluasi kesesuaian implementasi dengan project charter.
- Penyusunan dokumentasi teknis dan laporan akhir.

### Nadya Aulia Tiarani

- Implementasi Apache Spark Structured Streaming.
- Pembersihan, validasi, dan deduplikasi data.
- Penggabungan dan agregasi data.
- Analisis statistik, pola, tren, dan korelasi.
- Implementasi dan evaluasi threshold-based analytics.
- Pengembangan dashboard menggunakan Streamlit.

### Raden Aliyah Panji Anom

- Akuisisi data melalui Open-Meteo API.
- Konfigurasi Apache Kafka.
- Implementasi producer dan consumer.
- Konfigurasi Hadoop HDFS menggunakan Docker.
- Penyimpanan data mentah dalam format JSON.
- Penanganan duplikasi dan penimpaan data.
- Implementasi pencatatan offset Kafka.

## Fitur Sistem

- Pengambilan data secara berkala melalui API.
- Pengaliran data menggunakan Apache Kafka.
- Penyimpanan data mentah pada HDFS.
- Validasi dan deduplikasi data.
- Pengolahan data menggunakan Spark Structured Streaming.
- Penggabungan data berdasarkan lokasi dan waktu.
- Analisis statistik, tren, pola, dan korelasi.
- Peringatan menggunakan threshold-based analytics.
- Dashboard monitoring dengan pembaruan otomatis.

## Teknologi yang Digunakan

| Teknologi | Kegunaan |
|---|---|
| Python | Pengembangan pipeline data |
| Open-Meteo API | Sumber data |
| Apache Kafka 4.0.1 | Pengaliran data |
| Hadoop HDFS 3.2.1 | Penyimpanan data mentah |
| Apache Spark 4.0.1 | Pengolahan dan analisis data |
| Pandas | Pembacaan CSV pada dashboard |
| Streamlit | Visualisasi hasil pengolahan |
| Docker Compose | Pengelolaan container |
| Git & GitHub | Version control dan kolaborasi |

## Arsitektur Sistem

```mermaid
flowchart TD
    A[Open-Meteo Weather API] --> C[Python Producer]
    B[Open-Meteo Air Quality API] --> C
    C --> D[Kafka: data-cuaca]
    C --> E[Kafka: data-kualitas-udara]
    D --> F[Python Consumer]
    E --> F
    F --> G[HDFS: /data/cuaca]
    F --> H[HDFS: /data/udara]
    G --> I[Apache Spark Structured Streaming]
    H --> I
    I --> J[CSV Hasil Pengolahan]
    J --> K[Streamlit Dashboard]
```

### Alur Pemrosesan

1. Producer mengambil data dari Open-Meteo API dengan jeda 60 detik.
2. Data divalidasi sebelum dikirim melalui Kafka.
3. Consumer menerima pesan dan menyimpannya dalam HDFS.
4. Spark membaca data JSON dari HDFS secara berkala.
5. Spark melakukan pembersihan, deduplikasi, penggabungan, dan analisis.
6. Hasil pengolahan disimpan dalam format CSV.
7. Streamlit menampilkan hasil pengolahan melalui dashboard.

## Sumber Data

Data diperoleh melalui Open-Meteo Weather API dan Air Quality API.

- Lokasi: Pontianak, Kalimantan Barat
- Latitude: -0.0263
- Longitude: 109.3425
- Zona waktu sumber: UTC
- Zona waktu hasil pengolahan: WIB (UTC+7)

| Jenis Data | Parameter |
|---|---|
| Cuaca | Suhu, kelembapan, kecepatan angin |
| Kualitas udara | PM2.5, PM10, CO, NO₂, O₃, US AQI |

## Struktur Repository

```text
anabig-openmeteo/
│
├── .vscode/
├── bin/
├── config/
├── libs/
├── licenses/
├── logs/
├── site-docs/
│
├── data/
│   ├── audit_laporan.tar.gz
│   └── hasil_laporan.zip
│
├── docs/
│   └── PANDUAN_SPARK.md
│
├── legacy/
│   ├── clean/
│   │   ├── clean_cuaca.csv
│   │   └── clean_udara.csv
│   ├── cleaning.py
│   ├── consumer.py
│   └── pantau_hdfs.py
│
├── hasil/
│   ├── cuaca.csv
│   ├── udara.csv
│   ├── gabungan.csv
│   ├── ringkasan_harian.csv
│   ├── tren.csv
│   ├── pola_jam.csv
│   ├── korelasi.csv
│   └── peringatan.csv
│
├── runtime/
├── tests/
│   └── test_spark.py
│
├── .gitignore
├── cek_kualitas_data.py
├── common.py
├── consumer_to_hdfs.py
├── dashboard.py
├── docker-compose.yml
├── hadoop.env
├── LICENSE
├── NOTICE
├── producer_gabungan.py
├── README.md
├── requirements.txt
├── spark_streaming.py
└── thresholds.json
```

### Keterangan Direktori

| Direktori | Fungsi |
|---|---|
| data/ | Arsip data mentah dan hasil pengolahan untuk laporan |
| docs/ | Dokumentasi dan panduan teknis |
| legacy/ | Program dan data dari alur pengolahan sebelumnya |
| hasil/ | CSV hasil pengolahan Apache Spark |
| runtime/ | State dan data operasional lokal |
| tests/ | Pengujian fungsi pengolahan data |
| bin/, config/, libs/ | Distribusi dan konfigurasi Kafka lokal |
| logs/ | Log aktivitas Kafka lokal |
| site-docs/, licenses/ | Dokumentasi dan lisensi distribusi Kafka |

Folder `hasil/` dan `runtime/` merupakan folder lokal yang dihasilkan atau digunakan ketika sistem berjalan.

### Fungsi File Utama

| File | Fungsi |
|---|---|
| producer_gabungan.py | Mengambil dan mengirim data ke Kafka |
| consumer_to_hdfs.py | Menyimpan pesan Kafka dalam HDFS |
| common.py | Fungsi umum, fingerprint, dan kategori AQI |
| spark_streaming.py | Pembersihan, agregasi, dan analisis data |
| dashboard.py | Dashboard monitoring Streamlit |
| cek_kualitas_data.py | Pemeriksaan kualitas data mentah |
| thresholds.json | Konfigurasi ambang batas |
| docker-compose.yml | Konfigurasi layanan Docker |
| hadoop.env | Konfigurasi Hadoop |
| requirements.txt | Dependensi Python |
| tests/test_spark.py | Pengujian pengolahan data Spark |

## Instalasi dan Persiapan

### 1. Prasyarat

Pastikan perangkat telah memiliki:

- Git
- Python 3.11 atau 3.12 (disarankan)
- Docker Desktop
- Docker Compose
- Koneksi internet

### 2. Clone Repository

```bash
git clone https://github.com/mad-alyx/anabig-openmeteo.git
cd anabig-openmeteo
```

### 3. Instalasi Dependensi Python

```bash
python -m pip install -r requirements.txt
```

Dependensi yang digunakan:

```text
requests>=2.32,<3
kafka-python==3.0.13
hdfs>=2.7.3,<3
pyspark==4.0.1
pandas>=2.2,<3
streamlit>=1.37,<2
```

### 4. Konfigurasi Hadoop

Buat file baru bernama `hadoop.env` pada direktori utama proyek, sejajar dengan `docker-compose.yml`.

Isi file tersebut dengan konfigurasi berikut:

```env
CORE_CONF_fs_defaultFS=hdfs://namenode:9000
CORE_CONF_hadoop_http_staticuser_user=root
HDFS_CONF_dfs_replication=1
HDFS_CONF_dfs_permissions_enabled=false
```

Keterangan konfigurasi:

| Konfigurasi | Fungsi |
|---|---|
| CORE_CONF_fs_defaultFS | Menentukan alamat utama HDFS |
| CORE_CONF_hadoop_http_staticuser_user | Menentukan pengguna HTTP Hadoop |
| HDFS_CONF_dfs_replication | Menentukan jumlah replika data |
| HDFS_CONF_dfs_permissions_enabled | Menonaktifkan pemeriksaan izin HDFS untuk pengembangan lokal |

Pastikan nama file adalah `hadoop.env`, bukan `hadoop.env.txt`.

File ini tidak disertakan dalam repository karena tercantum pada `.gitignore`, sehingga perlu dibuat secara manual setelah melakukan clone.

Konfigurasi tersebut hanya digunakan untuk lingkungan pengembangan lokal dan tidak disarankan untuk penggunaan produksi.

## Cara Menjalankan Sistem

Pastikan Docker Desktop sudah aktif.

Seluruh perintah berikut dijalankan dari direktori utama proyek.

### 1. Menjalankan Kafka dan Hadoop

```bash
docker compose up -d kafka namenode datanode
```

Periksa status container:

```bash
docker compose ps
```

Periksa kondisi HDFS:

```bash
docker exec namenode hdfs dfsadmin -safemode get
```

Tunggu hingga safe mode nonaktif, kemudian buat direktori penyimpanan:

```bash
docker exec namenode hdfs dfs -mkdir -p /data/cuaca /data/udara
```

### 2. Membuat Topic Kafka

Topic data cuaca:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic data-cuaca --partitions 1 --replication-factor 1
```

Topic kualitas udara:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic data-kualitas-udara --partitions 1 --replication-factor 1
```

Periksa daftar topic:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### 3. Menjalankan Consumer

Buka terminal pertama.

```bash
python consumer_to_hdfs.py
```

Consumer menerima pesan Kafka dan menyimpannya dalam HDFS.

Contoh output:

```text
Kafka Consumer aktif. Menunggu data...
[TERSIMPAN] /data/cuaca/cuaca_<hash>.json
[TERSIMPAN] /data/udara/udara_<hash>.json
```

Apabila data identik sudah tersimpan:

```text
[DUPLIKAT] Data sudah ada
```

### 4. Menjalankan Producer

Buka terminal kedua.

```bash
python producer_gabungan.py
```

Producer mengambil data melalui Open-Meteo API dengan jeda 60 detik.

Data yang identik dengan pengiriman terakhir tidak dikirim ulang. Karena interval pembaruan API berbeda, observasi baru tidak selalu tersedia setiap menit.

### 5. Menjalankan Apache Spark

Buka terminal ketiga.

```bash
docker compose up -d spark
```

Pantau aktivitas Spark:

```bash
docker logs -f spark
```

Contoh output:

```text
[batch 0] 26 data unik diproses -> /app/hasil/
```

Jumlah data dan nomor batch bergantung pada observasi yang tersedia.

Spark membaca data HDFS dan menghasilkan CSV dalam folder `hasil/`.

### 6. Menjalankan Dashboard

Buka terminal keempat.

```bash
python -m streamlit run dashboard.py
```

Akses dashboard melalui browser:

http://localhost:8501

Aktifkan fitur Auto-update untuk membaca ulang hasil Spark secara otomatis setiap satu menit atau sesuai interval yang dipilih.

## Akses Layanan

| Layanan | Alamat |
|---|---|
| Kafka Broker | localhost:9092 |
| HDFS NameNode | http://localhost:9870 |
| HDFS DataNode | http://localhost:9864 |
| Streamlit | http://localhost:8501 |

## Penyimpanan Data HDFS

Data mentah disimpan dalam struktur berikut:

```text
/data/
├── cuaca/
└── udara/
```

Setiap pesan disimpan dalam format JSON dengan nama file berbasis hash SHA-256.

Consumer memeriksa keberadaan file sebelum melakukan penyimpanan dan mencatat offset Kafka setelah penyimpanan berhasil atau data identik telah tersedia.

Untuk melihat isi HDFS:

```bash
docker exec namenode hdfs dfs -ls /data
```

Untuk melihat jumlah file:

```bash
docker exec namenode hdfs dfs -count /data/cuaca /data/udara
```

Untuk melihat checkpoint Spark:

```bash
docker exec namenode hdfs dfs -ls /checkpoints
```

## Pengolahan Data dengan Apache Spark

Tahapan pengolahan meliputi:

1. Pembacaan JSON dari HDFS.
2. Validasi lokasi, waktu, dan parameter.
3. Penyaringan nilai yang tidak sesuai rentang.
4. Deduplikasi berdasarkan jenis data, lokasi, dan waktu.
5. Konversi zona waktu UTC ke WIB.
6. Agregasi data per jam.
7. Penggabungan data cuaca dan kualitas udara.
8. Analisis statistik, tren, dan korelasi.
9. Identifikasi kondisi berdasarkan ambang batas.
10. Penyimpanan hasil pengolahan dalam CSV.

Spark menggunakan checkpoint untuk menyimpan progres pembacaan dan state pengolahan.

## Output Pengolahan

| File | Keterangan |
|---|---|
| hasil/cuaca.csv | Data cuaca bersih |
| hasil/udara.csv | Data kualitas udara bersih |
| hasil/gabungan.csv | Data gabungan berdasarkan lokasi dan jam |
| hasil/ringkasan_harian.csv | Ringkasan statistik harian |
| hasil/tren.csv | Perubahan dan tren antarjam |
| hasil/pola_jam.csv | Pola kondisi berdasarkan jam |
| hasil/korelasi.csv | Korelasi antarvariabel |
| hasil/peringatan.csv | Riwayat peringatan |

CSV diperbarui oleh Spark ketika batch baru diproses.

## Threshold-Based Analytics

Sistem menggunakan metode berbasis aturan untuk mengidentifikasi nilai yang mencapai atau melampaui ambang batas.

| Parameter | Ambang Batas |
|---|---|
| Suhu | ≥ 34 °C |
| Kelembapan | ≥ 95% |
| Kecepatan angin | ≥ 30 km/jam |
| PM2.5 | ≥ 55,5 µg/m³ |
| PM10 | ≥ 155 µg/m³ |
| US AQI | ≥ 101 |

Konfigurasi dapat disesuaikan melalui file `thresholds.json`.

Perubahan konfigurasi akan digunakan ketika Spark menjalankan batch pemrosesan berikutnya.

Ambang batas cuaca, PM2.5, dan PM10 merupakan batas peringatan operasional proyek, bukan standar resmi penetapan kondisi ekstrem. US AQI mengacu pada kategori US EPA.

Sistem tidak menggunakan Machine Learning maupun melakukan prediksi kondisi lingkungan.

## Dashboard

Dashboard menyediakan fitur:

- Kondisi cuaca terbaru.
- Grafik suhu, kelembapan, dan kecepatan angin.
- Informasi PM2.5, PM10, dan US AQI.
- Ringkasan harian.
- Analisis pola dan tren.
- Korelasi antarvariabel.
- Riwayat peringatan.
- Data gabungan cuaca dan kualitas udara.
- Pembaruan otomatis.

## Menjalankan Dashboard Menggunakan Data Historis

Dashboard dapat dijalankan tanpa mengaktifkan Kafka, HDFS, dan Spark menggunakan arsip hasil pengolahan yang tersedia pada folder `data/`.

Ekstrak arsip:

```bash
python -m zipfile -e data/hasil_laporan.zip .
```

Pastikan folder `hasil/` telah tersedia.

Kemudian jalankan:

```bash
python -m streamlit run dashboard.py
```

Data yang ditampilkan merupakan snapshot hasil pengolahan yang digunakan dalam laporan akhir, bukan data terkini.

Cadangkan folder `hasil/` apabila sebelumnya sudah berisi data lain. Jangan mengekstrak arsip ketika Spark sedang menulis hasil pengolahan.

## Pengujian Sistem

### 1. Pemeriksaan Kualitas Data

```bash
python cek_kualitas_data.py
```

Program membaca arsip:

```text
data/audit_laporan.tar.gz
```

Pemeriksaan meliputi:

- Data kosong.
- Data duplikat.
- Nilai di luar rentang.
- JSON rusak.
- Ketidaksesuaian format waktu.
- Kesenjangan waktu pengamatan.

### 2. Pengujian Apache Spark

```bash
docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit --master local[2] /app/tests/test_spark.py
```

Skenario pengujian meliputi:

- Validasi, deduplikasi, dan konversi zona waktu.
- Penggabungan data berdasarkan lokasi dan waktu.
- Pemeriksaan nilai di bawah, tepat pada, dan di atas ambang batas.
- Ringkasan harian.
- Penghitungan tren pada data yang memiliki kesenjangan waktu.

Pengujian berhasil apabila unittest menghasilkan output `OK`.

### 3. Pengujian Pemulihan Consumer

1. Jalankan producer dan consumer.
2. Hentikan consumer menggunakan Ctrl+C.
3. Biarkan producer dan Kafka tetap aktif.
4. Tunggu sampai producer mengirimkan observasi baru.
5. Jalankan kembali consumer.
6. Periksa apakah data yang masih tersedia di Kafka berhasil disimpan ke HDFS.

Pemulihan bergantung pada pencatatan offset dan masa retensi pesan Kafka.

## Menghentikan Sistem

Urutan penghentian sistem:

1. Hentikan producer menggunakan Ctrl+C.
2. Tunggu consumer menyelesaikan pesan, kemudian hentikan consumer.
3. Tunggu Spark menyelesaikan batch terakhir.
4. Hentikan dashboard menggunakan Ctrl+C.
5. Hentikan layanan Docker.

```bash
docker compose stop spark
docker compose stop kafka namenode datanode
```

Menekan Ctrl+C pada terminal `docker logs -f spark` hanya menghentikan tampilan log, bukan container Spark.

**Peringatan:** Jangan menjalankan `docker compose down -v` apabila data Kafka, HDFS, dan checkpoint masih diperlukan, karena perintah tersebut menghapus volume penyimpanan.

## Troubleshooting

| Permasalahan | Solusi |
|---|---|
| pip tidak dikenali | Gunakan `python -m pip` |
| hadoop.env tidak ditemukan | Buat file hadoop.env sesuai konfigurasi di atas |
| Kafka gagal terhubung | Periksa status container dan port 9092 |
| Port 9092 sudah digunakan | Pastikan Kafka lokal dan Kafka Docker tidak berjalan bersamaan |
| HDFS dalam safe mode | Tunggu hingga NameNode siap |
| Consumer hanya menunggu | Pastikan producer aktif dan terdapat observasi baru |
| Consumer menampilkan DUPLIKAT | Data dengan identitas sama telah tersimpan |
| Spark PATH_NOT_FOUND | Periksa direktori /data/cuaca dan /data/udara |
| Folder hasil belum tersedia | Periksa log container Spark |
| Dashboard tidak diperbarui | Periksa producer, consumer, Spark, serta Auto-update |

## Keterbatasan Sistem

- Sistem belum beroperasi selama 24 jam secara berkelanjutan.
- Pemantauan menggunakan satu titik koordinat.
- Data bergantung pada ketersediaan Open-Meteo API.
- Data bersumber dari model atmosfer, bukan sensor lokal.
- Konfigurasi sistem ditujukan untuk pengembangan lokal.


## Dokumentasi Proyek

- [Source Code](https://github.com/mad-alyx/anabig-openmeteo)
- [Panduan Spark](docs/PANDUAN_SPARK.md)
- [Arsip Data Mentah](data/audit_laporan.tar.gz)
- [Arsip Hasil Pengolahan](data/hasil_laporan.zip)


## Referensi

- [Open-Meteo Weather API](https://open-meteo.com/en/docs)
- [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api)
- [Open-Meteo Licence](https://open-meteo.com/en/licence)
- [Apache Kafka](https://kafka.apache.org/)
- [Apache Hadoop](https://hadoop.apache.org/)
- [Apache Spark](https://spark.apache.org/)
- [Streamlit](https://docs.streamlit.io/)
- [US EPA — AQI Basics](https://www.airnow.gov/aqi/aqi-basics/)

## Atribusi Data

Data bersumber dari Open-Meteo dan Copernicus Atmosphere Monitoring Service (CAMS) dengan memperhatikan ketentuan atribusi CC BY 4.0.

Data telah melalui proses pembersihan, penggabungan, dan agregasi oleh kelompok.

---

**Kelompok 8 | Analisis Big Data | Sistem Informasi | Universitas Tanjungpura | 2026**