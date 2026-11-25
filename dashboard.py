import subprocess
import sys
from datetime import datetime

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Dashboard Cuaca Pontianak", layout="wide")
st.title("Dashboard Monitoring Cuaca Pontianak")
st.caption("Sumber: Open-Meteo API → Kafka → HDFS → cleaning.py")


@st.cache_data(ttl=30)
def muat(path):
    return pd.read_csv(path, parse_dates=["waktu"])


def jalankan_cleaning():
    """Jalankan cleaning.py (HDFS -> CSV bersih). Hasilnya disimpan di session_state."""
    try:
        hasil = subprocess.run([sys.executable, "cleaning.py"],
                               capture_output=True, text=True, timeout=300)
        ok = hasil.returncode == 0
        log = hasil.stdout if ok else (hasil.stderr[-600:] or hasil.stdout)
    except Exception as e:  # timeout, file tidak ada, dll
        ok, log = False, str(e)
    muat.clear()
    st.session_state["cleaning"] = {
        "ok": ok, "log": log, "waktu": datetime.now().strftime("%H:%M:%S")}


# ---- Sidebar ----
st.sidebar.header("Pembaruan data")
auto = st.sidebar.checkbox("Auto-update", value=True)
menit = st.sidebar.number_input("Setiap (menit)", min_value=1, value=15, step=1,
                                disabled=not auto)
if st.sidebar.button("Perbarui sekarang"):
    with st.spinner("Mengambil data dari HDFS dan membersihkan..."):
        jalankan_cleaning()

st.sidebar.header("Batas cuaca ekstrem")
batas_suhu = st.sidebar.number_input("Suhu ≥ (°C)", value=34.0)
batas_angin = st.sidebar.number_input("Angin ≥ (km/h)", value=30.0)
batas_lembap = st.sidebar.number_input("Kelembapan ≥ (%)", value=95.0)


# ---- Isi dashboard: dirender ulang otomatis tiap N menit kalau auto-update aktif ----
@st.fragment(run_every=f"{int(menit)}m" if auto else None)
def tampil():
    if auto:
        jalankan_cleaning()

    info = st.session_state.get("cleaning")
    if info:
        if info["ok"]:
            st.caption(f"Pembaruan terakhir: {info['waktu']}"
                       + (f" · berikutnya sekitar {int(menit)} menit lagi" if auto else ""))
        else:
            st.warning(f"Pembaruan gagal pukul {info['waktu']}. Yang ditampilkan adalah "
                       f"data CSV terakhir. Cek Docker/HDFS.\n\n{info['log']}")

    try:
        cuaca = muat("clean/clean_cuaca.csv")
    except FileNotFoundError:
        st.error("clean/clean_cuaca.csv belum ada. Jalankan python cleaning.py dulu.")
        return

    terbaru = cuaca.iloc[-1]
    sebelum = cuaca.iloc[-2] if len(cuaca) > 1 else terbaru

    umur = (datetime.now() - terbaru["waktu"].to_pydatetime()).total_seconds() / 60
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

    ekstrem = (terbaru["suhu"] >= batas_suhu or terbaru["kecepatan_angin"] >= batas_angin
               or terbaru["kelembapan"] >= batas_lembap)
    c4.metric("Status", "EKSTREM" if ekstrem else "Normal")

    st.subheader("Tren")
    st.line_chart(cuaca.set_index("waktu")["suhu"], y_label="Suhu (°C)")
    col_a, col_b = st.columns(2)
    col_a.line_chart(cuaca.set_index("waktu")["kelembapan"], y_label="Kelembapan (%)")
    col_b.line_chart(cuaca.set_index("waktu")["kecepatan_angin"], y_label="Angin (km/h)")

    try:
        udara = muat("clean/clean_udara.csv")
        st.subheader("Kualitas udara")
        u = udara.iloc[-1]
        d1, d2, d3 = st.columns(3)
        d1.metric("PM2.5", u["pm2_5"])
        d2.metric("PM10", u["pm10"])
        d3.metric("US AQI", u["us_aqi"])
        st.line_chart(udara.set_index("waktu")[["pm2_5", "pm10"]])
    except FileNotFoundError:
        pass

    with st.expander("Lihat tabel data bersih"):
        st.dataframe(cuaca.sort_values("waktu", ascending=False), width="stretch")

    if info:
        with st.expander("Log pembaruan terakhir (jumlah data mentah → bersih)"):
            st.code(info["log"])


tampil()