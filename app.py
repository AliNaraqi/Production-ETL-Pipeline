"""
dashboard/app.py
Pipeline observability dashboard.
Shows: pipeline run history, DuckDB table stats, validation results,
and live mart data previews.

Run:  streamlit run dashboard/app.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).parent.parent))
import config
from ingestion.loader import get_table_stats, query
from validation.reporter import load_validation_history

st.set_page_config(
    page_title="ETL Pipeline Monitor",
    page_icon="⬡",
    layout="wide",
)

# ── CSS ───────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@300;400;500&family=Fraunces:ital,wght@0,300;0,500;1,300&display=swap');

html, body, [class*="css"] {
    font-family: 'JetBrains Mono', monospace;
    background: #FAFAF7;
    color: #1A1A17;
}
.main .block-container { padding: 2rem 2.5rem; max-width: 1300px; }
h1, h2, h3 { font-family: 'Fraunces', serif !important; font-weight: 500 !important; }

.stat-card {
    background: #fff;
    border: 1px solid #E8E6DE;
    border-top: 3px solid;
    border-radius: 6px;
    padding: 14px 18px;
    flex: 1;
}
.stat-value { font-size: 26px; font-weight: 500; font-family: 'Fraunces', serif; }
.stat-label { font-size: 10px; letter-spacing: 0.1em; text-transform: uppercase; color: #888; margin-top: 2px; }

.run-row {
    background: #fff;
    border: 1px solid #E8E6DE;
    border-left: 3px solid;
    border-radius: 4px;
    padding: 10px 14px;
    margin: 5px 0;
    display: flex;
    gap: 16px;
    align-items: center;
    font-size: 12px;
}
.run-ok   { border-left-color: #15803d; }
.run-fail { border-left-color: #b91c1c; }
.run-ts   { color: #888; min-width: 160px; }
.run-id   { color: #4338ca; min-width: 100px; }
.run-badge-ok   { background:#dcfce7; color:#166534; padding:2px 8px; border-radius:3px; font-size:11px; }
.run-badge-fail { background:#fee2e2; color:#991b1b; padding:2px 8px; border-radius:3px; font-size:11px; }

.section-head {
    font-size: 10px; letter-spacing: 0.12em; text-transform: uppercase;
    color: #888; border-bottom: 1px solid #E8E6DE;
    padding-bottom: 6px; margin: 1.5rem 0 0.75rem;
    font-family: 'JetBrains Mono', monospace;
}

[data-testid="stDataFrame"] { border: 1px solid #E8E6DE !important; border-radius: 6px; }
</style>
""", unsafe_allow_html=True)

PLOT_CFG = dict(
    paper_bgcolor="#FAFAF7", plot_bgcolor="#FAFAF7",
    font=dict(family="JetBrains Mono, monospace", color="#1A1A17", size=11),
    margin=dict(l=40, r=10, t=30, b=30),
)

# ── Load data ─────────────────────────────────────────────────────────────────
@st.cache_data(ttl=30)
def get_stats():
    try:
        return get_table_stats()
    except Exception:
        return pd.DataFrame()

@st.cache_data(ttl=30)
def get_val_history():
    return load_validation_history(50)

@st.cache_data(ttl=30)
def get_run_history():
    p = config.RUN_LOG_PATH
    if not p.exists():
        return []
    lines = p.read_text().strip().splitlines()
    return [json.loads(l) for l in lines if l.strip()][-30:]

@st.cache_data(ttl=30)
def mart_query(sql):
    try:
        return query(sql)
    except Exception:
        return pd.DataFrame()

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown("# ⬡ ETL Pipeline")
st.markdown(
    '<p style="color:#888;font-size:12px;margin-top:-8px;">'
    "Open Meteo · DuckDB · dbt · Great Expectations · Prefect"
    "</p>",
    unsafe_allow_html=True,
)

runs      = get_run_history()
val_hist  = get_val_history()
stats_df  = get_stats()

# ── KPIs ─────────────────────────────────────────────────────────────────────
st.markdown('<div class="section-head">Overview</div>', unsafe_allow_html=True)
c1, c2, c3, c4, c5 = st.columns(5)

total_runs = len(runs)
success_runs = sum(1 for r in runs if r.get("status") == "success")
last_run_ts = runs[-1]["timestamp"][:16].replace("T", " ") if runs else "—"

total_val_checks  = sum(
    sum(t.get("total_checks", 0) for t in r["tables"].values())
    for r in val_hist
) if val_hist else 0
total_val_passed  = sum(
    sum(t.get("passed", 0) for t in r["tables"].values())
    for r in val_hist
) if val_hist else 0
val_rate = f"{total_val_passed / total_val_checks:.0%}" if total_val_checks else "—"

mart_rows = sum(
    r["row_count"] for r in stats_df.to_dict("records")
    if r.get("schema") == "marts"
) if not stats_df.empty else 0

def stat(col, label, value, color, sub=""):
    col.markdown(
        f'<div class="stat-card" style="border-top-color:{color};">'
        f'<div class="stat-value">{value}</div>'
        f'<div class="stat-label">{label}</div>'
        f'{"<div style=\"font-size:11px;color:#888;margin-top:3px;\">"+sub+"</div>" if sub else ""}'
        f'</div>',
        unsafe_allow_html=True,
    )

stat(c1, "Pipeline Runs",     total_runs,       "#4338ca")
stat(c2, "Successful",        success_runs,     "#15803d", f"of {total_runs}")
stat(c3, "Last Run",          last_run_ts,      "#b45309")
stat(c4, "Validation Pass %", val_rate,         "#0891b2", f"{total_val_passed}/{total_val_checks} checks")
stat(c5, "Mart Rows",         f"{mart_rows:,}", "#6b21a8")

# ── Warehouse table counts ────────────────────────────────────────────────────
if not stats_df.empty:
    st.markdown('<div class="section-head">Warehouse — Table Row Counts</div>', unsafe_allow_html=True)
    schema_colors = {"raw": "#cbd5e1", "staging": "#93c5fd", "marts": "#6ee7b7"}
    fig = go.Figure()
    for schema in ["raw", "staging", "marts"]:
        sub = stats_df[stats_df["schema"] == schema]
        if sub.empty:
            continue
        fig.add_trace(go.Bar(
            name=schema,
            x=sub["table"],
            y=sub["row_count"],
            marker_color=schema_colors.get(schema, "#ccc"),
            text=sub["row_count"].apply(lambda x: f"{x:,}"),
            textposition="outside",
        ))
    fig.update_layout(**PLOT_CFG, barmode="group", height=280,
                      legend=dict(orientation="h", y=1.1),
                      yaxis=dict(gridcolor="#E8E6DE", linecolor="#E8E6DE",
                                 tickfont=dict(color="#888")),
                      xaxis=dict(gridcolor="#E8E6DE", linecolor="#E8E6DE",
                                 tickfont=dict(color="#888")))
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

# ── Validation history ────────────────────────────────────────────────────────
if val_hist:
    st.markdown('<div class="section-head">Validation History</div>', unsafe_allow_html=True)
    col_a, col_b = st.columns([2, 1])

    with col_a:
        rows = []
        for r in val_hist:
            ts = r["timestamp"][:16].replace("T", " ")
            total = sum(t.get("total_checks", 0) for t in r["tables"].values())
            passed = sum(t.get("passed", 0) for t in r["tables"].values())
            ok = r.get("all_passed", False)
            badge = '<span class="run-badge-ok">PASS</span>' if ok else '<span class="run-badge-fail">FAIL</span>'
            rows.append(f"""
            <div class="run-row {'run-ok' if ok else 'run-fail'}">
              <span class="run-ts">{ts}</span>
              <span class="run-id">{r['run_id'][:8]}</span>
              <span style="flex:1;color:#555;">{passed}/{total} checks passed</span>
              {badge}
            </div>""")
        st.markdown("".join(rows[-10:]), unsafe_allow_html=True)

    with col_b:
        # Pass rate trend
        trend = [
            {
                "run": i,
                "pass_rate": (
                    sum(t.get("passed", 0) for t in r["tables"].values()) /
                    max(sum(t.get("total_checks", 0) for t in r["tables"].values()), 1)
                )
            }
            for i, r in enumerate(val_hist[-15:])
        ]
        if trend:
            fig2 = go.Figure(go.Scatter(
                x=[t["run"] for t in trend],
                y=[t["pass_rate"] for t in trend],
                mode="lines+markers",
                line=dict(color="#15803d", width=2),
                marker=dict(color="#15803d", size=6),
                fill="tozeroy",
                fillcolor="rgba(21,128,61,0.08)",
            ))
            fig2.update_layout(**PLOT_CFG, height=200,
                               yaxis=dict(tickformat=".0%", gridcolor="#E8E6DE",
                                          linecolor="#E8E6DE", tickfont=dict(color="#888")),
                               xaxis=dict(gridcolor="#E8E6DE", linecolor="#E8E6DE",
                                          tickfont=dict(color="#888")))
            st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})

# ── Mart data previews ────────────────────────────────────────────────────────
st.markdown('<div class="section-head">Mart Previews</div>', unsafe_allow_html=True)

tab1, tab2, tab3 = st.tabs(["Sales Daily", "Customer LTV", "Weather Daily"])

with tab1:
    df = mart_query("SELECT * FROM marts.mart_sales_daily ORDER BY order_date DESC LIMIT 200")
    if not df.empty:
        col1, col2 = st.columns(2)
        with col1:
            rev = df.groupby("order_date")["total_revenue"].sum().reset_index()
            fig = px.line(rev, x="order_date", y="total_revenue", title="Daily Revenue")
            fig.update_traces(line_color="#4338ca")
            fig.update_layout(**PLOT_CFG, height=240)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
        with col2:
            cat = df.groupby("category")["total_revenue"].sum().reset_index().sort_values("total_revenue")
            fig2 = px.bar(cat, x="total_revenue", y="category", orientation="h", title="Revenue by Category")
            fig2.update_traces(marker_color="#6ee7b7")
            fig2.update_layout(**PLOT_CFG, height=240)
            st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})
        st.dataframe(df.head(20), use_container_width=True, hide_index=True)
    else:
        st.info("No mart data yet. Run the pipeline first.")

with tab2:
    df2 = mart_query("SELECT * FROM marts.mart_customer_ltv ORDER BY lifetime_revenue DESC LIMIT 200")
    if not df2.empty:
        col1, col2 = st.columns(2)
        with col1:
            seg = df2["rfm_segment"].value_counts().reset_index()
            fig = px.pie(seg, names="rfm_segment", values="count", title="RFM Segments")
            fig.update_layout(**PLOT_CFG, height=260)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
        with col2:
            fig2 = px.scatter(df2, x="order_count", y="lifetime_revenue",
                              color="rfm_segment", title="Orders vs LTV",
                              hover_data=["customer_id"])
            fig2.update_layout(**PLOT_CFG, height=260)
            st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})
        st.dataframe(df2[["customer_id","first_name","last_name","rfm_segment",
                           "lifetime_revenue","order_count","recency_days"]].head(20),
                     use_container_width=True, hide_index=True)
    else:
        st.info("No customer LTV data yet. Run the pipeline first.")

with tab3:
    df3 = mart_query("""
        SELECT * FROM marts.mart_weather_daily
        ORDER BY weather_date DESC, city LIMIT 200
    """)
    if not df3.empty:
        fig = px.line(df3, x="weather_date", y="avg_temp_c", color="city",
                      title="Daily Average Temperature by City")
        fig.update_layout(**PLOT_CFG, height=280)
        st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
        st.dataframe(df3[["weather_date","city","avg_temp_c","total_precipitation_mm",
                           "avg_wind_kmh","dominant_condition","comfort_score"]].head(30),
                     use_container_width=True, hide_index=True)
    else:
        st.info("No weather mart data yet. Run the pipeline first.")

# ── Quick launch ──────────────────────────────────────────────────────────────
st.markdown('<div class="section-head">Quick Actions</div>', unsafe_allow_html=True)
c1, c2, c3 = st.columns(3)
with c1:
    if st.button("▶  Run Full ETL Pipeline", use_container_width=True):
        with st.spinner("Running pipeline… (this takes ~30s)"):
            try:
                from pipelines.etl_pipeline import etl_pipeline
                result = etl_pipeline(fail_on_validation_errors=False)
                st.success(f"Pipeline complete! dbt={'✓' if result['dbt_run_ok'] else '✗'}")
                st.cache_data.clear()
                st.rerun()
            except Exception as e:
                st.error(f"Pipeline failed: {e}")
with c2:
    if st.button("🔄  Refresh Dashboard", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
with c3:
    val_reports = sorted((config.BASE_DIR / "reports").glob("validation_*.html"), reverse=True)
    if val_reports:
        st.markdown(
            f"[📄 Latest Validation Report]({val_reports[0].name})",
            help="Open the most recent GE HTML report",
        )
