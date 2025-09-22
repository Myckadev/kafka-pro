import os
import json
import requests
import pandas as pd
import streamlit as st
import matplotlib.pyplot as plt

HDFS_NN = os.getenv("HDFS_NAMENODE", "http://localhost:9870")
BASE = os.getenv("HDFS_BASE_PATH", "/hdfs-data")
HDFS_USER = os.getenv("HDFS_USER", "hdfs")

st.set_page_config(page_title="Météo – Visualisations", layout="wide")
st.title("Météo – Visualisations")

col1, col2, col3 = st.columns([2, 2, 1])
with col1:
    country = st.text_input("Pays", "France")
with col2:
    city = st.text_input("Ville", "Paris")
with col3:
    refresh = st.number_input("Auto-refresh (s)", min_value=0, max_value=120, value=0, step=5)

alerts_dir = f"{BASE}/{country}/{city}/alerts"
alerts_list_url = f"{HDFS_NN}/webhdfs/v1{alerts_dir}?op=LISTSTATUS&user.name={HDFS_USER}"
agg_list_url = f"{HDFS_NN}/webhdfs/v1{BASE}/aggregates/?op=LISTSTATUS&user.name={HDFS_USER}"


@st.cache_data(ttl=15)
def list_alert_files(url: str):
    r = requests.get(url, timeout=5)
    if not r.ok:
        return []
    files = r.json().get("FileStatuses", {}).get("FileStatus", [])
    files = [
        f for f in files
        if f.get("type") == "FILE" and f.get("pathSuffix", "").endswith(".jsonl")
    ]
    files.sort(key=lambda f: f.get("modificationTime", 0))
    return [f["pathSuffix"] for f in files]


@st.cache_data(ttl=15)
def load_alerts_from_dir(dir_path: str, files: list[str]) -> pd.DataFrame:
    frames = []
    for name in files[-1000:]:
        url = f'{HDFS_NN}/webhdfs/v1{dir_path}/{name}?op=OPEN&user.name={HDFS_USER}'
        r = requests.get(url, timeout=5, allow_redirects=True)
        if not r.ok or not r.text.strip():
            continue
        try:
            lines = [json.loads(l) for l in r.text.strip().splitlines() if l.strip()]
            if lines:
                frames.append(pd.DataFrame(lines))
        except Exception:
            # skip unreadable file
            continue
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    if "event_time" in df.columns:
        df["event_time"] = pd.to_datetime(df["event_time"])
        df = df.sort_values("event_time")
    return df


@st.cache_data(ttl=30)
def list_agg_files(url: str):
    r = requests.get(url, timeout=5)
    if not r.ok:
        return []
    data = r.json()
    files = [x["pathSuffix"] for x in data.get("FileStatuses", {}).get("FileStatus", []) if x.get("type") == "FILE"]
    files.sort()
    return files

st.subheader("Alerts (JSONL)")

N = st.slider("Afficher les N dernières lignes", 1, 2000, 200)
files = list_alert_files(alerts_list_url)
df = load_alerts_from_dir(alerts_dir, files)

if df.empty:
    st.info("Aucune alerte trouvée pour cette ville (pour l’instant).")
else:
    st.dataframe(df.tail(N), use_container_width=True, height=320)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Évolution de la température**")
        fig1, ax1 = plt.subplots()
        ax1.plot(df["event_time"], df["temperature"])
        ax1.set_xlabel("Temps")
        ax1.set_ylabel("Température (°C)")
        st.pyplot(fig1, use_container_width=True)

    with c2:
        st.markdown("**Évolution de la vitesse du vent**")
        fig2, ax2 = plt.subplots()
        ax2.plot(df["event_time"], df["windspeed"])
        ax2.set_xlabel("Temps")
        ax2.set_ylabel("Vent (m/s)")
        st.pyplot(fig2, use_container_width=True)

    st.markdown("**Nombre d'alertes par niveau (vent/chaleur)**")
    levels = pd.DataFrame(columns=["type", "level"])
    if "wind_alert_level" in df.columns:
        levels = pd.concat([levels, pd.DataFrame({"type": "vent", "level": df["wind_alert_level"]})])
    if "heat_alert_level" in df.columns:
        levels = pd.concat([levels, pd.DataFrame({"type": "chaleur", "level": df["heat_alert_level"]})])
    if not levels.empty:
        counts = levels.value_counts().rename("count").reset_index()
        pivot = counts.pivot(index="level", columns="type", values="count").fillna(0).astype(int)
        st.bar_chart(pivot)

st.subheader("Agrégats (parquet) – derniers fichiers")
agg_files = list_agg_files(agg_list_url)
if agg_files:
    st.write(agg_files[-10:])
else:
    st.info("Aucun fichier d’agrégats trouvé pour le moment.")

if refresh and refresh > 0:
    st.caption(f"Auto-refresh toutes les {refresh}s")
    try:
        st.autorefresh(interval=refresh * 1000, key="autoref")
    except Exception:
        import time
        time.sleep(refresh)
        try:
            st.rerun()
        except Exception:
            st.experimental_rerun()
