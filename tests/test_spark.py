
"""Uji pembersihan, dedup, gabungan, agregasi, tren, dan threshold."""

import json
import os
import sys
import unittest

from pyspark.sql import functions as F

AKAR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, AKAR)

import spark_streaming as s  # noqa: E402

L = "Pontianak, Kalimantan Barat"


class UjiPengolahan(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = s.buat_spark()
        cls.spark.sparkContext.setLogLevel("ERROR")

        with open(
            os.path.join(AKAR, "thresholds.json"),
            encoding="utf-8"
        ) as f:
            cls.batas = json.load(f)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def olah(self, baris, hanya=None):
        kolom = ["jenis", "lokasi", "waktu"] + s.SEMUA

        skema = ", ".join(
            f"{c} string" if i < 3 else f"{c} double"
            for i, c in enumerate(kolom)
        )

        df = self.spark.createDataFrame(
            [[b.get(c) for c in kolom] for b in baris],
            skema
        )

        data = s.dedup(s.bersihkan(df))
        hasil = s.olah(data, self.batas)

        # Ambil hanya tabel yang dibutuhkan.
        nama_tabel = hanya if hanya is not None else hasil.keys()

        return {
            n: t.orderBy(*u).select(
                *[
                    F.col(c).cast("string").alias(c)
                    if tipe == "timestamp" else F.col(c)
                    for c, tipe in t.dtypes
                ]
            ).collect()
            for n in nama_tabel
            for t, u in [hasil[n]]
        }

    def cuaca(
        self,
        waktu,
        suhu=30.0,
        lembap=80.0,
        angin=10.0
    ):
        return {
            "jenis": "cuaca",
            "lokasi": L,
            "waktu": waktu,
            "suhu": suhu,
            "kelembapan": lembap,
            "kecepatan_angin": angin
        }

    def udara(
        self,
        waktu,
        pm25=10.0,
        pm10=20.0,
        aqi=60.0
    ):
        return {
            "jenis": "udara",
            "lokasi": L,
            "waktu": waktu,
            "pm2_5": pm25,
            "pm10": pm10,
            "us_aqi": aqi
        }

    def test_dedup_data_tidak_valid_dan_zona_waktu(self):
        h = self.olah(
            [self.cuaca("2026-11-25T08:00")] * 3
            + [
                self.cuaca(
                    "2026-11-25T08:15",
                    suhu=999.0
                ),
                self.cuaca("rusak"),
                self.cuaca(
                    "2026-11-25T08:30",
                    suhu=None
                )
            ]
        )

        self.assertEqual(len(h["cuaca"]), 1)

        self.assertEqual(
            h["cuaca"][0]["waktu"],
            "2026-11-25 15:00:00"
        )

    def test_gabung_per_lokasi_dan_jam(self):
        h = self.olah([
            self.cuaca(
                "2026-11-25T08:00",
                suhu=29.0
            ),
            self.cuaca(
                "2026-11-25T08:45",
                suhu=31.0
            ),
            self.udara(
                "2026-11-25T08:00",
                pm25=12.0
            ),
            self.cuaca("2026-11-25T09:00")
        ])

        a, b = h["gabungan"]

        self.assertEqual(
            (a["suhu"], a["pm2_5"], a["lengkap"]),
            (30.0, 12.0, True)
        )

        self.assertEqual(
            (b["pm2_5"], b["lengkap"]),
            (None, False)
        )

    def test_threshold_di_batas(self):
        baris = []
        diharapkan = {}

        nomor = 0

        for param, aturan in self.batas.items():
            batas = aturan["batas"]

            for nilai, kena in (
                (batas - 0.1, False),
                (batas, True),
                (batas + 0.1, True)
            ):
                if param in s.CUACA:
                    data = self.cuaca(
                        f"2026-11-25T08:{nomor:02d}",
                        suhu=20.0,
                        lembap=50.0,
                        angin=5.0
                    )
                else:
                    data = self.udara(
                        f"2026-11-25T08:{nomor:02d}",
                        pm25=1.0,
                        pm10=1.0,
                        aqi=1.0
                    )

                data[param] = nilai
                baris.append(data)

                if kena:
                    diharapkan[param] = (
                        diharapkan.get(param, 0) + 1
                    )

                nomor += 1

        # Seluruh skenario threshold diproses sekaligus.
        hasil = self.olah(
            baris,
            hanya=["peringatan"]
        )

        aktual = {}

        for r in hasil["peringatan"]:
            param = r["parameter"]
            aktual[param] = aktual.get(param, 0) + 1

        self.assertEqual(aktual, diharapkan)

    def test_ringkasan_harian(self):
        h = self.olah([
            self.cuaca(
                "2026-11-25T05:00",
                suhu=30.0
            ),
            self.cuaca(
                "2026-11-25T06:00",
                suhu=36.0
            ),
            self.udara(
                "2026-11-25T05:00",
                aqi=160.0
            )
        ])

        r = h["ringkasan_harian"][0]

        self.assertEqual(
            (
                r["suhu_rata"],
                r["suhu_min"],
                r["suhu_maks"]
            ),
            (33.0, 30.0, 36.0)
        )

        self.assertEqual(r["jumlah_peringatan"], 2)
        self.assertEqual(
            r["kategori_aqi_terburuk"],
            "Tidak sehat"
        )
        self.assertEqual(
            r["kondisi"],
            "Perlu perhatian"
        )

    def test_tren_tidak_melompati_celah(self):
        h = self.olah([
            self.cuaca(
                "2026-11-25T01:00",
                suhu=28.0
            ),
            self.cuaca(
                "2026-11-25T02:00",
                suhu=30.0
            ),
            self.cuaca(
                "2026-11-25T05:00",
                suhu=25.0
            )
        ])

        self.assertEqual(
            [r["suhu_tren"] for r in h["tren"]],
            [None, "Naik", None]
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
