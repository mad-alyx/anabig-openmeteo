import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

WIB = timezone(timedelta(hours=7))

st.set_page_config(page_title="Dashboard Cuaca Pontianak", layout="wide")
st.title("Dashboard Monitoring Cuaca dan Kualitas Udara Pontianak")
st.caption("Sumber: Open-Meteo API → Kafka → HDFS → Spark Structured Streaming")


def muat(nama):
    df = pd.read_csv(f"hasil/{nama}.csv")
    for kolom in ("waktu", "jam"):
        if kolom in df:
            df[kolom] = pd.to_datetime(df[kolom])
    return df


# ---- Sidebar ----
st.sidebar.header("Pembaruan data")
auto = st.sidebar.checkbox("Auto-update", value=True)
menit = st.sidebar.number_input("Setiap (menit)", min_value=1, value=1, step=1,
                                disabled=not auto)
st.sidebar.button("Perbarui sekarang")  # klik = halaman membaca ulang hasil Spark

with open("thresholds.json", encoding="utf-8") as f:
    BATAS = json.load(f)
st.sidebar.header("Batas peringatan")
for aturan in BATAS.values():
    st.sidebar.write(f"{aturan['label']}: ≥ {aturan['batas']} {aturan['satuan']}")
st.sidebar.caption("Ubah di thresholds.json; berlaku saat Spark memproses data berikutnya.")


# ---- Isi dashboard: dirender ulang otomatis tiap N menit kalau auto-update aktif ----
@st.fragment(run_every=f"{int(menit)}m" if auto else None)
def tampil():
    try:
        cuaca = muat("cuaca")
        udara = muat("udara")
        gabungan = muat("gabungan")
        harian = muat("ringkasan_harian")
        tren = muat("tren")
        pola = muat("pola_jam")
        korelasi = muat("korelasi")
        peringatan = muat("peringatan")
    except FileNotFoundError:
        st.error("Hasil Spark belum ada. Jalankan container spark dulu (lihat PANDUAN).")
        return
    if cuaca.empty:
        st.warning("Belum ada data cuaca yang valid.")
        return

    terbaru = cuaca.iloc[-1]
    sebelum = cuaca.iloc[-2] if len(cuaca) > 1 else terbaru

    sekarang = datetime.now(WIB).replace(tzinfo=None)
    umur = (sekarang - terbaru["waktu"].to_pydatetime()).total_seconds() / 60
    st.caption(f"Data terbaru dari Open-Meteo: {terbaru['waktu']:%H:%M} WIB "
               f"({int(umur)} menit lalu) · total {len(cuaca)} baris unik. "
               "Nilai cuaca dari API baru berubah tiap ±15 menit.")

    st.subheader(f"Kondisi terbaru ({terbaru['waktu']:%d %b %Y, %H:%M} WIB)")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Suhu (°C)", terbaru["suhu"], round(terbaru["suhu"] - sebelum["suhu"], 2))
    c2.metric("Kelembapan (%)", terbaru["kelembapan"],
              round(terbaru["kelembapan"] - sebelum["kelembapan"], 2))
    c3.metric("Angin (km/h)", terbaru["kecepatan_angin"],
              round(terbaru["kecepatan_angin"] - sebelum["kecepatan_angin"], 2))

    # status dinilai Spark; di sini hanya mengambil peringatan untuk pembacaan terbaru
    waktu_terbaru = {"cuaca": terbaru["waktu"]}
    if not udara.empty:
        waktu_terbaru["udara"] = udara.iloc[-1]["waktu"]
    aktif = peringatan[peringatan["waktu"] == peringatan["sumber"].map(waktu_terbaru)]
    c4.metric("Status", "Perlu perhatian" if len(aktif) else "Normal")
    for _, p in aktif.iterrows():
        st.warning(f"{p['keterangan']}: {p['nilai']} (batas {p['batas']})")

    st.subheader("Tren")
    st.line_chart(cuaca.set_index("waktu")["suhu"], y_label="Suhu (°C)")
    col_a, col_b = st.columns(2)
    col_a.line_chart(cuaca.set_index("waktu")["kelembapan"], y_label="Kelembapan (%)")
    col_b.line_chart(cuaca.set_index("waktu")["kecepatan_angin"], y_label="Angin (km/h)")

    if not udara.empty:
        st.subheader("Kualitas udara")
        u = udara.iloc[-1]
        d1, d2, d3 = st.columns(3)
        d1.metric("PM2.5", u["pm2_5"])
        d2.metric("PM10", u["pm10"])
        d3.metric("US AQI", u["us_aqi"])
        st.line_chart(udara.set_index("waktu")[["pm2_5", "pm10"]])

    st.subheader("Ringkasan harian")
    st.dataframe(harian, hide_index=True)

    st.subheader("Pola dan tren")
    e1, e2 = st.columns(2)
    e1.caption("Rata-rata suhu menurut jam (0–23)")
    e1.bar_chart(pola.set_index("jam_ke")["suhu"])
    e2.caption("Rata-rata PM2.5 menurut jam (0–23)")
    e2.bar_chart(pola.set_index("jam_ke")["pm2_5"])
    st.caption("Perubahan antar jam dan rata-rata bergerak 3 jam")
    st.dataframe(tren.sort_values("jam", ascending=False), hide_index=True)
    st.caption("Korelasi (-1 sampai 1). Belum bisa disimpulkan kalau jumlah_jam masih sedikit, "
               "dan korelasi bukan berarti sebab-akibat.")
    st.dataframe(korelasi, hide_index=True)

    with st.expander(f"Riwayat peringatan ({len(peringatan)})"):
        st.dataframe(peringatan.sort_values("waktu", ascending=False), hide_index=True)
    with st.expander("Data gabungan cuaca + kualitas udara per jam"):
        st.dataframe(gabungan.sort_values("jam", ascending=False), hide_index=True)


tampil()
