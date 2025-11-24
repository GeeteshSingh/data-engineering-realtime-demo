# analytics/streamlit_app.py (replace header with this)
import streamlit as st
from pathlib import Path
import pandas as pd
import glob, os
import plotly.express as px

# Use repo-relative absolute path so streamlit always finds the right folder
REPO_ROOT = Path(__file__).resolve().parent
DATA_DIR = REPO_ROOT / "output"

st.set_page_config(page_title="Live Events Analytics")
st.title("Realtime Events Analytics")

if not DATA_DIR.exists():
    SAMPLE = REPO_ROOT / "sample_data"
    if SAMPLE.exists():
        DATA_DIR = SAMPLE

st.set_page_config(page_title="Live Events Analytics")
st.title("Realtime Events Analytics (demo)")

st.write("DEBUG: looking for parquet in:", str(DATA_DIR))
if not DATA_DIR.exists():
    st.warning(f"No data yet. Start producer + consumer. (folder not found: {DATA_DIR})")
else:
    files = [f for f in glob.glob(str(DATA_DIR / "**" / "*.parquet"), recursive=True)]
    st.write("DEBUG: parquet files found:", len(files))
    if not files:
        st.warning("No parquet files yet. Start producer + consumer.")
    else:
        df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        df['event_time'] = pd.to_datetime(df['event_time'])
        st.write("Rows:", len(df))
        st.dataframe(df.tail(10))
        pv = df.groupby('page').size().reset_index(name='views')
        fig1 = px.bar(pv, x='page', y='views', title="Page Views")
        st.plotly_chart(fig1, width='stretch')
        avg = df.groupby('page')['duration'].mean().reset_index()
        fig2 = px.bar(avg, x='page', y='duration', title="Avg Duration (s)")
        st.plotly_chart(fig2, width='stretch')
        df_sorted = df.sort_values('event_time')
        df_counts = df_sorted.set_index('event_time').resample('10S').size().reset_index(name='count')
        fig3 = px.line(df_counts, x='event_time', y='count', title='Events per 10s')
        st.plotly_chart(fig3, width='stretch')