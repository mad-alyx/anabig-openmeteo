import json
import math
import tarfile
from datetime import datetime

# Rentang validasi mengikuti Spark
rentang = {
    "suhu": (-10, 50),
    "kelembapan": (0, 100),
    "kecepatan_angin": (0, 200),
    "pm2_5": (0, 1000),
    "pm10": (0, 1000),
    "us_aqi": (0, 500)
}

kolom = {
    "cuaca": ["suhu", "kelembapan", "kecepatan_angin"],
    "udara": ["pm2_5", "pm10", "carbon_monoxide",
              "nitrogen_dioxide", "ozone", "us_aqi"]
}

wajib = {
    "cuaca": kolom["cuaca"],
    "udara": ["pm2_5", "pm10", "us_aqi"]
}

interval = {"cuaca": 15, "udara": 60}


def angka(nilai):
    return (
        isinstance(nilai, (int, float))
        and not isinstance(nilai, bool)
        and math.isfinite(nilai)
    )


def periksa(arsip, jenis):
    total = 0
    kosong = 0
    angka_invalid = 0
    tidak_wajar = 0
    rusak = 0
    format_waktu = 0
    valid = 0

    unik = set()
    waktu_mentah = set()

    for file in arsip.getmembers():
        nama = file.name.removeprefix("./")

        if not file.isfile():
            continue

        if not nama.startswith(jenis + "/"):
            continue

        if not nama.endswith(".json"):
            continue

        total += 1

        # Pemeriksaan format JSON
        try:
            data = json.load(arsip.extractfile(file))

            if not isinstance(data, dict):
                raise ValueError("Bukan objek JSON")

        except (ValueError, UnicodeError):
            rusak += 1
            continue

        # Pemeriksaan data kosong
        if any(data.get(k) is None
               for k in kolom[jenis] + ["lokasi", "waktu"]):
            kosong += 1

        # Pemeriksaan tipe data angka
        if any(data.get(k) is not None and not angka(data[k])
               for k in wajib[jenis]):
            angka_invalid += 1

        # Pemeriksaan nilai di luar rentang
        luar_rentang = any(
            angka(data.get(k))
            and not rentang[k][0] <= data[k] <= rentang[k][1]
            for k in wajib[jenis]
        )

        if luar_rentang:
            tidak_wajar += 1

        # Pemeriksaan format waktu
        waktu = None

        try:
            waktu = datetime.fromisoformat(data["waktu"])
            waktu_mentah.add(waktu)

        except (ValueError, TypeError, KeyError):
            pass

        sesuai_format = (
            waktu is not None
            and data["waktu"] == waktu.strftime("%Y-%m-%dT%H:%M")
        )

        if not sesuai_format:
            format_waktu += 1

        # Validasi mengikuti aturan Spark
        if (
            not sesuai_format
            or data.get("lokasi") is None
            or any(not angka(data.get(k)) for k in wajib[jenis])
            or luar_rentang
        ):
            continue

        valid += 1

        # Identifikasi observasi unik
        unik.add((data["lokasi"], waktu))

    # Pemeriksaan kesenjangan waktu
    waktu_list = sorted(waktu_mentah)

    selisih = [
        (b - a).total_seconds() / 60
        for a, b in zip(waktu_list, waktu_list[1:])
    ]

    gap = [s for s in selisih if s > interval[jenis]]

    hilang = sum(
        int(s // interval[jenis]) - 1 for s in gap
    )

    print("\n" + jenis.upper())
    print("=" * 45)
    print("Jumlah berkas mentah     :", total)
    print("Data kosong              :", kosong)
    print("Angka tidak valid        :", angka_invalid)
    print("Nilai di luar rentang    :", tidak_wajar)
    print("JSON rusak               :", rusak)
    print("Format waktu berbeda     :", format_waktu)
    print("Tidak lolos validasi     :", total - valid)
    print("Lolos validasi           :", valid)
    print("Duplikat setelah validasi:", valid - len(unik))
    print("Data bersih dan unik     :", len(unik))
    print("Kesenjangan waktu        :", len(gap))
    print("Selisih terpanjang       :", int(max(gap, default=0)), "menit")
    print("Interval yang hilang     :", hilang)

    return total, valid, len(unik)


# Membaca arsip data mentah HDFS
with tarfile.open("data/audit_laporan.tar.gz", "r:gz") as arsip:
    hasil = [
        periksa(arsip, jenis)
        for jenis in ["cuaca", "udara"]
    ]

total, valid, unik = map(sum, zip(*hasil))

print("\nRINGKASAN")
print("=" * 45)
print("Data mentah          :", total)
print("Tidak lolos validasi :", total - valid)
print("Lolos validasi       :", valid)
print("Duplikat             :", valid - unik)
print("Data bersih dan unik :", unik)