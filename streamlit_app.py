"""Demo Streamlit: simulasi pipeline clickstream e-commerce (tanpa Kafka/Spark).

Data tiruan mengikuti generator.py, agregasi mengikuti spark_processor.py.
"""
import random
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

PRODUCTS = [
    (101, "Laptop ASUS ROG", "Electronics", 15_000_000),
    (102, "iPhone 15 Pro", "Electronics", 20_000_000),
    (103, "Kemeja Flanel Uniqlo", "Fashion", 399_000),
    (104, "Sepatu Nike Air Jordan", "Fashion", 2_500_000),
    (105, "Kopi Susu Gula Aren", "F&B", 25_000),
    (106, "Indomie Goreng 1 Dus", "F&B", 120_000),
]
ACTIONS = ["click", "add_to_cart", "click", "click", "purchase"]
DEVICES = ["mobile_android", "mobile_ios", "desktop_web"]
WIB = timezone(timedelta(hours=7))
MAX_EVENTS = 5000


def make_event(when):
    product_id, name, category, price = random.choice(PRODUCTS)
    return {
        "timestamp": when.replace(tzinfo=None),
        "user_id": random.randint(1000, 1050),
        "product_id": product_id,
        "product_name": name,
        "category": category,
        "price": price,
        "action": random.choice(ACTIONS),
        "device": random.choice(DEVICES),
    }


def seed_events(n=300):
    """Isi awal: n event tersebar pada 5 menit terakhir."""
    now = datetime.now(WIB)
    return [make_event(now - timedelta(seconds=(n - i))) for i in range(n)]


def aggregate(df):
    """Sama seperti Spark: harga > 100.000, jendela 1 menit per produk."""
    return (
        df[df["price"] > 100_000]
        .groupby([pd.Grouper(key="timestamp", freq="1min"), "product_name"])
        .agg(total_klik=("price", "size"), total_pendapatan=("price", "sum"))
        .reset_index()
        .rename(columns={"timestamp": "window_start", "product_name": "nama_produk"})
        .sort_values(["window_start", "total_klik"], ascending=False)
    )


def rupiah(value):
    return "Rp " + f"{value:,.0f}".replace(",", ".")


st.set_page_config(page_title="E-Commerce Clickstream", page_icon="🛒", layout="wide")
st.title("🛒 E-Commerce Clickstream Dashboard")
st.caption("Mode demo: data disimulasikan di dalam aplikasi, tanpa Kafka, Spark, atau PostgreSQL.")

if "events" not in st.session_state:
    st.session_state.events = seed_events()

with st.sidebar:
    live = st.toggle("Streaming langsung", value=True)
    per_tick = st.slider("Event baru tiap 2 detik", 1, 20, 3)
    categories = sorted({p[2] for p in PRODUCTS})
    chosen = st.multiselect("Kategori", categories, default=categories)
    if st.button("Reset data"):
        st.session_state.events = seed_events()


@st.fragment(run_every=2 if live else None)
def dashboard():
    if live:
        now = datetime.now(WIB)
        st.session_state.events += [make_event(now) for _ in range(per_tick)]
        st.session_state.events = st.session_state.events[-MAX_EVENTS:]

    df = pd.DataFrame(st.session_state.events)
    df = df[df["category"].isin(chosen)]
    if df.empty:
        st.info("Pilih minimal satu kategori di sidebar.")
        return

    sales = df[df["action"] == "purchase"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total event", f"{len(df):,}".replace(",", "."))
    c2.metric("Transaksi", f"{len(sales):,}".replace(",", "."))
    c3.metric("Pendapatan", rupiah(sales["price"].sum()))
    c4.metric("Rata-rata transaksi", rupiah(sales["price"].mean() if len(sales) else 0))

    left, right = st.columns(2)
    with left:
        st.subheader("Event per menit")
        st.line_chart(df.set_index("timestamp").resample("1min").size().rename("event"))
    with right:
        st.subheader("Pendapatan per kategori")
        st.bar_chart(sales.groupby("category")["price"].sum())

    left, right = st.columns(2)
    with left:
        st.subheader("Funnel aksi")
        st.bar_chart(df["action"].value_counts())
    with right:
        st.subheader("Perangkat")
        st.bar_chart(df["device"].value_counts())

    st.subheader("Agregasi per menit (produk di atas Rp 100.000)")
    st.caption("Mengikuti logika Spark: semua aksi dihitung, jadi total_pendapatan di tabel ini bukan penjualan riil.")
    st.dataframe(aggregate(df).head(30), hide_index=True)


dashboard()
