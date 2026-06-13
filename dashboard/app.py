"""
Streamlit monitoring dashboard.

Reads from Delta Lake tables (using the `deltalake` Python library — no JVM needed)
and renders live charts that auto-refresh every N seconds.
"""

import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from config.config import DELTA_AGG_PATH, DELTA_RAW_PATH, SYMBOLS

st.set_page_config(
    page_title="Stock Tick Monitor",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

ROOT = Path(__file__).parent.parent


# ── Data loaders ──────────────────────────────────────────────────────────────

@st.cache_data(ttl=4)          # cache result for 4 s; refresh aligns with trigger interval
def load_raw(tail: int = 2000) -> pd.DataFrame:
    """Load the most recent `tail` rows from the raw Delta table."""
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(DELTA_RAW_PATH)
        df = dt.to_pandas(columns=["symbol", "event_time", "close", "volume",
                                   "high", "low", "open", "tick_return", "notional"])
        df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
        df = df.sort_values("event_time").tail(tail)
        return df
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=4)
def load_agg() -> pd.DataFrame:
    """Load aggregated (windowed) data from Delta."""
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(DELTA_AGG_PATH)
        df = dt.to_pandas()
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
        df["window_end"]   = pd.to_datetime(df["window_end"], utc=True)
        df = df.sort_values("window_start")
        return df
    except Exception:
        return pd.DataFrame()


def _data_available() -> bool:
    return Path(DELTA_RAW_PATH).exists() and Path(DELTA_AGG_PATH).exists()


# ── Sidebar ───────────────────────────────────────────────────────────────────

with st.sidebar:
    st.title("⚙️ Controls")
    selected_symbol = st.selectbox("Symbol", SYMBOLS, index=0)
    refresh_secs    = st.slider("Auto-refresh (seconds)", 3, 30, 5)
    tail_rows       = st.slider("History window (ticks)", 100, 5000, 500, step=100)
    show_raw_table  = st.checkbox("Show raw data table", value=False)
    st.markdown("---")
    st.markdown("**Pipeline status**")
    raw_exists = Path(DELTA_RAW_PATH).exists()
    agg_exists = Path(DELTA_AGG_PATH).exists()
    st.markdown(f"Raw table: {'🟢' if raw_exists else '🔴'} `{DELTA_RAW_PATH}`")
    st.markdown(f"Agg table: {'🟢' if agg_exists else '🔴'} `{DELTA_AGG_PATH}`")
    st.markdown("---")
    st.caption("Kafka → PySpark → Delta Lake")


# ── Main layout ───────────────────────────────────────────────────────────────

st.title("📈 Real-Time Stock Tick Monitor")
st.caption("PySpark Structured Streaming → Delta Lake | auto-refreshing every "
           f"{refresh_secs}s")

if not _data_available():
    st.warning(
        "Delta tables not found yet — start the pipeline first:\n\n"
        "```bash\n"
        "# Terminal 1 – Kafka\n"
        "docker-compose up -d\n\n"
        "# Terminal 2 – Producer\n"
        "python -m producer.kafka_producer\n\n"
        "# Terminal 3 – Spark\n"
        "python -m streaming.spark_streaming\n"
        "```"
    )
    time.sleep(refresh_secs)
    st.rerun()

raw_df = load_raw(tail=tail_rows)
agg_df = load_agg()

if raw_df.empty:
    st.info("Waiting for first batch from Spark…")
    time.sleep(refresh_secs)
    st.rerun()

sym_raw = raw_df[raw_df["symbol"] == selected_symbol].copy()
sym_agg = agg_df[agg_df["symbol"] == selected_symbol].copy() if not agg_df.empty else pd.DataFrame()

# ── KPI row ───────────────────────────────────────────────────────────────────

last = sym_raw.iloc[-1] if not sym_raw.empty else None

col1, col2, col3, col4, col5 = st.columns(5)

if last is not None:
    prev_close  = sym_raw["close"].iloc[-2] if len(sym_raw) > 1 else last["close"]
    price_delta = last["close"] - prev_close

    col1.metric("Last Price",    f"${last['close']:.2f}", f"{price_delta:+.2f}")
    col2.metric("Volume (tick)", f"{last['volume']:,}")
    col3.metric("High",          f"${sym_raw['high'].max():.2f}")
    col4.metric("Low",           f"${sym_raw['low'].min():.2f}")
    col5.metric("Ticks",         f"{len(sym_raw):,}")
else:
    st.info(f"No data yet for {selected_symbol}")

st.markdown("---")

# ── Price chart ───────────────────────────────────────────────────────────────

row1_left, row1_right = st.columns([3, 1])

with row1_left:
    st.subheader(f"{selected_symbol} – Close Price")
    if not sym_raw.empty:
        fig = px.line(
            sym_raw, x="event_time", y="close",
            labels={"event_time": "Time", "close": "Price (USD)"},
            color_discrete_sequence=["#00b4d8"],
        )
        fig.update_layout(
            height=320, margin=dict(l=0, r=0, t=10, b=0),
            xaxis_title=None, yaxis_title="USD",
            plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
            font_color="white", xaxis=dict(gridcolor="#333"),
            yaxis=dict(gridcolor="#333"),
        )
        st.plotly_chart(fig, use_container_width=True)

with row1_right:
    st.subheader("All Symbols – Latest Price")
    latest_prices = (
        raw_df.sort_values("event_time")
        .groupby("symbol")["close"]
        .last()
        .reset_index()
        .rename(columns={"close": "price"})
    )
    fig2 = px.bar(
        latest_prices, x="symbol", y="price",
        color="symbol", color_discrete_sequence=px.colors.qualitative.Bold,
        labels={"price": "USD", "symbol": ""},
    )
    fig2.update_layout(
        height=320, showlegend=False, margin=dict(l=0, r=0, t=10, b=0),
        plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
        font_color="white", xaxis=dict(gridcolor="#333"),
        yaxis=dict(gridcolor="#333"),
    )
    st.plotly_chart(fig2, use_container_width=True)

# ── Volume + Aggregates ───────────────────────────────────────────────────────

row2_left, row2_right = st.columns(2)

with row2_left:
    st.subheader(f"{selected_symbol} – Volume per Tick")
    if not sym_raw.empty:
        fig3 = px.bar(
            sym_raw.tail(200), x="event_time", y="volume",
            color_discrete_sequence=["#48cae4"],
            labels={"event_time": "Time", "volume": "Volume"},
        )
        fig3.update_layout(
            height=280, margin=dict(l=0, r=0, t=10, b=0),
            plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
            font_color="white", showlegend=False,
            xaxis=dict(gridcolor="#333"), yaxis=dict(gridcolor="#333"),
        )
        st.plotly_chart(fig3, use_container_width=True)

with row2_right:
    st.subheader(f"{selected_symbol} – 1-min Window VWAP")
    if not sym_agg.empty and "vwap" in sym_agg.columns:
        fig4 = px.line(
            sym_agg.tail(60), x="window_start", y="vwap",
            color_discrete_sequence=["#f77f00"],
            labels={"window_start": "Window", "vwap": "VWAP (USD)"},
        )
        fig4.update_layout(
            height=280, margin=dict(l=0, r=0, t=10, b=0),
            plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
            font_color="white",
            xaxis=dict(gridcolor="#333"), yaxis=dict(gridcolor="#333"),
        )
        st.plotly_chart(fig4, use_container_width=True)
    else:
        st.info("Aggregated data will appear after the first window closes (~1 min).")

# ── Candlestick ───────────────────────────────────────────────────────────────

if not sym_agg.empty and all(c in sym_agg.columns for c in ["window_open", "window_high", "window_low", "window_close"]):
    st.subheader(f"{selected_symbol} – 1-min Candlestick (from aggregates)")
    candle = sym_agg.tail(60)
    fig5 = go.Figure(data=[go.Candlestick(
        x=candle["window_start"],
        open=candle["window_open"],
        high=candle["window_high"],
        low=candle["window_low"],
        close=candle["window_close"],
        increasing_line_color="#26a65b",
        decreasing_line_color="#e74c3c",
    )])
    fig5.update_layout(
        height=300, xaxis_rangeslider_visible=False,
        margin=dict(l=0, r=0, t=10, b=0),
        plot_bgcolor="#0e1117", paper_bgcolor="#0e1117",
        font_color="white",
        xaxis=dict(gridcolor="#333"), yaxis=dict(gridcolor="#333"),
    )
    st.plotly_chart(fig5, use_container_width=True)

# ── Raw data table ────────────────────────────────────────────────────────────

if show_raw_table and not sym_raw.empty:
    st.subheader("Raw Tick Data")
    st.dataframe(
        sym_raw.tail(100).sort_values("event_time", ascending=False),
        use_container_width=True,
        height=300,
    )

# ── Footer & auto-refresh ─────────────────────────────────────────────────────

st.markdown("---")
st.caption(
    f"Last render: {pd.Timestamp.now().strftime('%H:%M:%S')} | "
    f"Rows loaded: {len(raw_df):,} raw, {len(agg_df):,} aggregated | "
    "Stack: Kafka → PySpark Structured Streaming → Delta Lake → Streamlit"
)

time.sleep(refresh_secs)
st.rerun()
