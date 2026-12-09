"""Live dashboard over the stream job's output (docs/streaming-kafka.md, section 5, task 4).

    uv run --group stream streamlit run streaming/dashboard.py

Reads the per-batch partials in data/stream/ (hot, hitrate, metrics) and refreshes every few seconds, so it can run
next to the producer and stream_job. Game titles come from data/replay/catalog.parquet; games missing from it are
shown by app_id.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import altair as alt
import pandas as pd
import pyarrow.dataset as ds
import streamlit as st

STREAM = Path("data/stream")
CATALOG = Path("data/replay/catalog.parquet")
MANIFEST = Path("data/replay/stream_manifest.json")

# Fixed model -> color (categorical slots 1-4 of the dataviz reference palette, validated): a model keeps its color.
MODELS = ["sasrec", "ease", "als", "pop_recent"]
COLORS = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100"]
MODEL_COLOR = alt.Scale(domain=MODELS, range=COLORS)


def read_partials(name: str) -> pd.DataFrame | None:
    """All batch_id=NNNNNN/ partials of one table. None while nothing has been written (or a batch is mid-rewrite)."""
    path = STREAM / name
    if not path.exists():
        return None
    try:
        return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()
    except (OSError, ValueError):  # Spark is replacing a batch directory right now; next refresh picks it up
        return None


@st.cache_data
def catalog() -> pd.DataFrame:
    return pd.read_parquet(CATALOG, columns=["app_id", "title"])


@st.cache_data
def reference() -> dict:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))["reference_hit_rate"]


def kpis(metrics: pd.DataFrame) -> None:
    m = metrics.sort_values("batch_id")
    last = m.iloc[-1]
    c = st.columns(6)
    c[0].metric("Review đã xử lý", f"{int(m['rows'].sum()):,}")
    c[1].metric("Micro-batch", f"{len(m):,}")
    c[2].metric("Ngày sự kiện mới nhất", m["date_max"].max().strftime("%d/%m/%y"))
    c[3].metric("Batch cuối (review/s)", f"{last['rows'] / max(last['end'] - last['start'], 1e-9):,.0f}")
    c[4].metric("Độ trễ p50 batch cuối", f"{last['latency_p50_ms'] / 1000:,.1f} s")
    c[5].metric("Độ trễ p95 batch cuối", f"{last['latency_p95_ms'] / 1000:,.1f} s")


def hot_section(hot: pd.DataFrame, days: int, top_n: int) -> None:
    end = hot["date"].max()
    start = end - dt.timedelta(days=days - 1)
    w = hot[(hot["date"] >= start) & (hot["date"] <= end)]
    g = (w.groupby("app_id", as_index=False)[["positives", "reviews"]].sum()
         .nlargest(top_n, ["positives", "reviews"]).merge(catalog(), on="app_id", how="left"))
    g["game"] = g["title"].fillna("app " + g["app_id"].astype(str))
    g["positive %"] = (100 * g["positives"] / g["reviews"]).round(1)

    st.subheader(f"Đang hot: {start} → {end}")
    st.caption(f"Top {top_n} game theo số review tích cực trong {days} ngày sự kiện gần nhất (event time `date`).")
    bars = alt.Chart(g).mark_bar(color=COLORS[0], cornerRadiusEnd=4, height={"band": 0.7}).encode(
        x=alt.X("positives:Q", title="Review tích cực"),
        y=alt.Y("game:N", sort="-x", title=None, axis=alt.Axis(labelLimit=320)),
        tooltip=["game", "app_id", alt.Tooltip("positives:Q", format=","), alt.Tooltip("reviews:Q", format=","),
                 "positive %"],
    )
    st.altair_chart(bars, width="stretch")
    with st.expander("Bảng"):
        st.dataframe(g[["game", "app_id", "positives", "reviews", "positive %"]], hide_index=True)


def hitrate_section(hr: pd.DataFrame) -> None:
    weekly = hr.groupby(["week", "model"], as_index=False)[["events", "hits"]].sum()
    weekly["hit_rate"] = weekly["hits"] / weekly["events"]
    weekly["week"] = pd.to_datetime(weekly["week"])

    st.subheader("Hit-rate top-20 theo tuần")
    st.caption("Sự kiện = review tích cực của user có top-20; trúng = game nằm trong top-20 của mô hình đó. "
               "Tuần bắt đầu thứ Hai, theo ngày review. Tuần cuối có thể chưa đủ dữ liệu.")
    hover = alt.selection_point(fields=["week"], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(weekly).encode(
        x=alt.X("week:T", title="Tuần", axis=alt.Axis(format="%d/%m")),
        y=alt.Y("hit_rate:Q", title="Hit-rate", axis=alt.Axis(format=".2f")),
        color=alt.Color("model:N", scale=MODEL_COLOR, title="Mô hình", sort=MODELS),
    )
    lines = base.mark_line(strokeWidth=2)
    points = base.mark_point(size=64, filled=True).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("week:T", format="%d/%m/%Y"), "model",
                 alt.Tooltip("hit_rate:Q", format=".4f"), alt.Tooltip("hits:Q", format=","),
                 alt.Tooltip("events:Q", format=",")],
    ).add_params(hover)
    rule = alt.Chart(weekly).mark_rule(color="#9c9a92").encode(x="week:T").transform_filter(hover)
    st.altair_chart(lines + rule + points, width="stretch")

    ref = reference()["models"]
    tot = hr.groupby("model", as_index=False)[["events", "hits"]].sum()
    tot["hit-rate"] = (tot["hits"] / tot["events"]).round(4)
    tot["tham chiếu (đủ replay)"] = [round(ref[m]["hits"] / ref[m]["covered_positive_rows"], 4) for m in tot["model"]]
    tot["% sự kiện đã qua"] = [round(100 * e / ref[m]["covered_positive_rows"], 1)
                              for m, e in zip(tot["model"], tot["events"], strict=True)]
    tot = tot.set_index("model").reindex([m for m in MODELS if m in set(tot["model"])]).reset_index()
    st.dataframe(tot, hide_index=True)


def speed_section(metrics: pd.DataFrame) -> None:
    m = metrics.sort_values("batch_id").copy()
    m["throughput"] = m["rows"] / (m["end"] - m["start"]).clip(lower=1e-9)
    st.subheader("Tốc độ và độ trễ theo micro-batch")
    st.caption("Độ trễ = lúc batch xử lý xong − `sent_at` của producer.")
    left, right = st.columns(2)
    tp = alt.Chart(m).mark_line(strokeWidth=2, color=COLORS[0]).encode(
        x=alt.X("batch_id:Q", title="Batch"),
        y=alt.Y("throughput:Q", title="Review/giây"),
        tooltip=["batch_id", alt.Tooltip("rows:Q", format=","), alt.Tooltip("throughput:Q", format=",.0f")],
    )
    left.altair_chart(tp.properties(title="Throughput"), width="stretch")
    lat = m.melt(id_vars="batch_id", value_vars=["latency_p50_ms", "latency_p95_ms"], var_name="q",
                 value_name="ms").replace({"q": {"latency_p50_ms": "p50", "latency_p95_ms": "p95"}})
    lat["s"] = lat["ms"] / 1000
    lc = alt.Chart(lat).mark_line(strokeWidth=2).encode(
        x=alt.X("batch_id:Q", title="Batch"),
        y=alt.Y("s:Q", title="Giây"),
        color=alt.Color("q:N", scale=alt.Scale(domain=["p50", "p95"], range=COLORS[:2]), title=None),
        tooltip=["batch_id", "q", alt.Tooltip("s:Q", format=",.2f")],
    )
    right.altair_chart(lc.properties(title="Độ trễ"), width="stretch")


def main() -> None:
    st.set_page_config(page_title="Steam stream", layout="wide")
    st.title("Steam reviews: streaming")
    with st.sidebar:
        refresh = st.slider("Làm mới (giây)", 2, 30, 5)
        days = st.selectbox("Cửa sổ 'đang hot' (ngày)", [1, 3, 7], index=1)
        top_n = st.slider("Số game hot", 5, 20, 10)

    @st.fragment(run_every=refresh)
    def live() -> None:
        metrics, hot, hr = read_partials("metrics"), read_partials("hot"), read_partials("hitrate")
        if metrics is None or hot is None or hr is None or metrics.empty:
            st.info("Chưa có dữ liệu trong data/stream/. Chạy producer và stream_job (xem streaming/README.md).")
            return
        kpis(metrics)
        hot_section(hot, days, top_n)
        hitrate_section(hr)
        speed_section(metrics)

    live()


if __name__ == "__main__":
    main()
