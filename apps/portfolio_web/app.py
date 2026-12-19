import json
import os
import re

import pandas as pd
import streamlit as st
import duckdb
from minio import Minio

# ---------------------------------------------------------------------------
# DuckDB Connection Manager
# ---------------------------------------------------------------------------
def resolve_duckdb_path():
    env_path = os.environ.get("PF_DUCKDB_PATH")
    if env_path and os.path.exists(env_path):
        return env_path
    for candidate in (
        "/workspace/dags/datitos_nam.duckdb",
        "dags/datitos_nam.duckdb",
        "../dags/datitos_nam.duckdb",
    ):
        if os.path.exists(candidate):
            return candidate
    return env_path or "dags/datitos_nam.duckdb"

st.set_page_config(
    page_title="Datitos NAM Portfolio",
    page_icon="🍔",
    layout="wide",
)

st.title("🍔 Datitos NAM Portfolio (MVP)")

# ---------------------------------------------------------------------------
# Config & MinIO Connection
# ---------------------------------------------------------------------------
IS_DOCKER = os.path.exists("/.dockerenv")
DEFAULT_MINIO = "pf-minio:9000" if IS_DOCKER else "localhost:9100"

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", DEFAULT_MINIO)
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
PUBLIC_BUCKET = os.environ.get("PF_BUCKET_PUBLIC", "nam-pf-public")
DIFF_BUCKET = os.environ.get("PF_BUCKET_DIFF", "nam-pf-diff")

@st.cache_resource
def get_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )

@st.cache_data(ttl=300)
def get_available_banks():
    """List available banks by querying DuckDB directly."""
    db_path = resolve_duckdb_path()
    try:
        with duckdb.connect(db_path, read_only=True) as con:
            df = con.execute("SELECT DISTINCT bank_id FROM fact_offers").df()
        return sorted(df["bank_id"].tolist())
    except Exception as e:
        st.sidebar.error(f"Error querying banks ({db_path}): {e}")
        return []

@st.cache_data(ttl=120)
def fetch_json(key, bucket=PUBLIC_BUCKET):
    response = None
    try:
        client = get_minio_client()
        response = client.get_object(bucket, key)
        return json.loads(response.read().decode("utf-8"))
    except Exception:
        return None
    finally:
        if response is not None:
            response.close()
            response.release_conn()



# ---------------------------------------------------------------------------
# Sidebar & Discovery
# ---------------------------------------------------------------------------
st.sidebar.header("Configuration")
st.sidebar.caption(f"🔌 MinIO: `{MINIO_ENDPOINT}`")

available_banks = get_available_banks()

if not available_banks:
    st.error("❌ No banks/partners found in DuckDB. Please ensure the pipeline has built the database.")
    st.stop()

bank_options = ["Todos"] + available_banks
bank = st.sidebar.selectbox("Seleccionar Institución / Partner", bank_options)
prefix = f"latest/{bank}" if bank != "Todos" else "latest"

# ---------------------------------------------------------------------------
# Data Loading
# ---------------------------------------------------------------------------
with st.spinner(f"Loading data for {bank}..."):
    db_path = resolve_duckdb_path()
    # Build query base
    base_query = """
        SELECT f.bank_id, r.name as title, f.discount_pct, f.valid_days, 
               l.commune as location, c.card_name as card_type, 
               f.discount_cap, f.expiration_date, f.online,
               f.d_lunes, f.d_martes, f.d_miercoles, f.d_jueves, f.d_viernes, f.d_sabado, f.d_domingo
        FROM fact_offers f
        JOIN dim_restaurants r ON f.restaurant_id = r.restaurant_id
        JOIN dim_locations l ON f.location_id = l.location_id
        JOIN dim_card_types c ON f.card_type_id = c.card_type_id
    """

    try:
        with duckdb.connect(db_path, read_only=True) as con:
            if bank == "Todos":
                df = con.execute(base_query).df()
            else:
                df = con.execute(base_query + " WHERE f.bank_id = ?", [bank]).df()
    except Exception as e:
        st.error("❌ No se pudo conectar a DuckDB.")
        st.code(str(e))
        st.stop()

    if bank == "Todos":
        all_qa = True
        for b in available_banks:
            b_prefix = f"latest/{b}"
            meta = fetch_json(f"{b_prefix}/metadata.json")
            if meta:
                all_qa = all_qa and meta.get("qa_passed", False)

        metadata = {
            "record_count": len(df),
            "qa_passed": all_qa,
            "published_at": "Mixed (Multiple Banks)"
        }
        qa_report = None
        diff_summary = None

    else:
        # Mandatory metadata for scraper banks, optional for manual ones
        metadata = fetch_json(f"{prefix}/metadata.json")
        if metadata:
            metadata["record_count"] = len(df)
        else:
            # Fallback for manual sources (Copec, WOM, etc)
            metadata = {
                "record_count": len(df),
                "qa_passed": True,  # Assumed manual validation
                "published_at": "Manual Source"
            }

        # Optional
        qa_report = fetch_json(f"{prefix}/qa_report.json")

        # DuckDB Diff Loading (nam-pf-diff)
        diff_summary = None
        if metadata and "dag_run_id" in metadata:
            run_id = metadata.get("dag_run_id")
            published_at = metadata.get("published_at")

            diff_date = None
            if published_at and "T" in published_at:
                diff_date = published_at.split("T")[0]
            elif run_id:
                match = re.search(r'(\d{4}-\d{2}-\d{2})', run_id)
                if match:
                    diff_date = match.group(1)

            if run_id and diff_date:
                diff_key = f"duckdb/dt={diff_date}/run_id={run_id}/diff_summary.json"
                diff_summary = fetch_json(diff_key, bucket=DIFF_BUCKET)

if df is None:
    st.error(f"⚠️ Database query failed.")
    st.stop()
if metadata is None:
    st.error(f"⚠️ Metadata missing and fallback failed.")
    st.stop()

# ---------------------------------------------------------------------------
# Header KPIs
# ---------------------------------------------------------------------------
st.subheader(f"📊 {bank.capitalize()} Key Metrics")
col1, col2, col3, col4 = st.columns(4)

total_offers = metadata.get("record_count", len(df))
qa_passed = metadata.get("qa_passed", False)
published_at = metadata.get("published_at", "N/A")

# Format date nicely
try:
    published_fmt = pd.to_datetime(published_at).strftime("%Y-%m-%d %H:%M")
except Exception:
    published_fmt = published_at

col1.metric("Total Offers", total_offers)
col2.metric("QA Passed", "✅ Yes" if qa_passed else "❌ No")
col3.metric("Last Published", published_fmt)

if diff_summary and "counts" in diff_summary:
    counts = diff_summary["counts"]
    diff_str = f"+{counts.get('added',0)} / -{counts.get('removed',0)} / ~{counts.get('changed',0)}"
    col4.metric("Daily Changes", diff_str)
else:
    col4.metric("Daily Changes", "N/A", help="Diff summary not available for this run.")

# ---------------------------------------------------------------------------
# Filterable Data Table
# ---------------------------------------------------------------------------
st.markdown("---")
st.subheader("🛍️ Offers Catalog")

# Filters
f_col1, f_col2, f_col3, f_col4 = st.columns(4)
title_q = f_col1.text_input("Search Title", "")

loc_list = sorted([str(x) for x in df["location"].dropna().unique().tolist() if x])
loc_q = f_col2.multiselect("Search Location (Commune)", options=loc_list, default=[])

card_types = sorted([str(x) for x in df["card_type"].dropna().unique().tolist() if x])
card_q = f_col3.multiselect("Card Type", options=card_types, default=[])

weekdays = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
days_q = f_col4.multiselect("Valid on Day(s)", options=weekdays, default=[])

filtered_df = df.copy()
if title_q:
    filtered_df = filtered_df[filtered_df["title"].str.contains(title_q, case=False, na=False, regex=False)]
if loc_q:
    filtered_df = filtered_df[filtered_df["location"].isin(loc_q)]
if card_q:
    filtered_df = filtered_df[filtered_df["card_type"].isin(card_q)]
if days_q:
    day_cols = []
    for d in days_q:
        if d == "Lunes": day_cols.append("d_lunes")
        elif d == "Martes": day_cols.append("d_martes")
        elif d == "Miércoles": day_cols.append("d_miercoles")
        elif d == "Jueves": day_cols.append("d_jueves")
        elif d == "Viernes": day_cols.append("d_viernes")
        elif d == "Sábado": day_cols.append("d_sabado")
        elif d == "Domingo": day_cols.append("d_domingo")
    
    # Filter by OR (if they select multiple days, show offers valid in any of those days)
    if day_cols:
        mask = filtered_df[day_cols[0]] == True
        for col in day_cols[1:]:
            mask = mask | (filtered_df[col] == True)
        filtered_df = filtered_df[mask]

if bank == "Todos":
    # Show bank_id explicitly when viewing all banks
    display_cols = ["bank_id", "title", "discount_pct", "valid_days", "location", "card_type", "discount_cap", "expiration_date", "online"]
else:
    display_cols = ["title", "discount_pct", "valid_days", "location", "card_type", "discount_cap", "expiration_date", "online"]

# Ensure columns actually exist before trying to display them
display_cols = [c for c in display_cols if c in filtered_df.columns]

st.dataframe(
    filtered_df[display_cols],
    use_container_width=True,
    hide_index=True
)
st.markdown(f"**Showing {len(filtered_df)} of {len(df)} offers.**")


# ---------------------------------------------------------------------------
# QA details & Diff details
# ---------------------------------------------------------------------------
st.markdown("---")
b_col1, b_col2 = st.columns(2)

with b_col1:
    st.subheader("✅ Data Quality Details")
    if qa_report and "checks" in qa_report:
        for m_name, check in qa_report["checks"].items():
            status_icon = "🟢" if check["status"] == "PASS" else ("🟡" if check["status"] == "WARN" else "🔴")
            st.markdown(f"{status_icon} **{m_name}**: {check['detail']}")
    else:
        st.info("No QA report details found for this bank.")

with b_col2:
    st.subheader("🔄 Daily Changes Breakdown")
    if diff_summary:
        status = diff_summary.get("status", "N/A")
        st.markdown(f"**Status:** `{status}`")
        
        if "counts" in diff_summary:
            counts = diff_summary["counts"]
            m_col1, m_col2, m_col3 = st.columns(3)
            m_col1.metric("Added", counts.get("added", 0))
            m_col2.metric("Removed", counts.get("removed", 0))
            m_col3.metric("Changed", counts.get("changed", 0))
            
            st.markdown("---")
            t_col1, t_col2, t_col3 = st.columns(3)
            t_col1.metric("Current Offers", counts.get("current_total", 0))
            t_col2.metric("Previous Offers", counts.get("previous_total", 0))
            id_churn = counts.get("id_churn", 0)
            if id_churn > 0:
                t_col3.metric("🔄 ID Churn", id_churn)
            
        if status == "fallback":
            st.caption("ℹ️ No previous snapshot to compare against (fallback mode).")
    else:
        st.info("⚠️ Diff no disponible")

