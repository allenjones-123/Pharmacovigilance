import streamlit as st
import duckdb
import pandas as pd
import json
from pipeline import extract_signals_with_ai

st.set_page_config(
    page_title="AegisMed Enterprise Suite",
    page_icon="🛡️",
    layout="wide"
)

st.title("🛡️ AegisMed: Autonomous Pharmacovigilance Suite")
st.markdown("##### *Production Stack Managed by dbt Core™ & DuckDB Analytical Warehouse*")
st.markdown("---")

# =====================================================================
# DATA RETRIEVAL LAYERS (Connected directly to dbt Models)
# =====================================================================
def load_silver_registry():
    """Queries the dbt Silver Staging Table for granular, relational rows."""
    conn = duckdb.connect('data/aegis.db')
    try:
        df = conn.execute("""
            SELECT internal_id, source_ref, drug_name, dosage, symptom, severity, resolved, ingested_at 
            FROM stg_adverse_events 
            ORDER BY ingested_at DESC
        """).df()
    except duckdb.CatalogException:
        # Fallback if dbt run hasn't been executed yet
        df = pd.DataFrame()
    finally:
        conn.close()
    return df

def load_gold_aggregates():
    """Queries the dbt Gold Analytical View for fast metric rollups."""
    conn = duckdb.connect('data/aegis.db')
    try:
        df = conn.execute("SELECT drug_name, severity, total_cases, active_escalations FROM fct_safety_metrics").df()
    except duckdb.CatalogException:
        df = pd.DataFrame()
    finally:
        conn.close()
    return df

def save_sandbox_entry_to_medallion(source_ref, drug_name, dosage, symptom, severity, resolved):
    """
    To maintain instant feedback in the UI sandbox, this simulates 
    writing directly to the active staging table layer.
    """
    conn = duckdb.connect('data/aegis.db')
    try:
        conn.execute("""
            INSERT INTO stg_adverse_events (source_ref, drug_name, dosage, symptom, severity, resolved, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """, (source_ref, drug_name, dosage, symptom, severity, resolved))
    except Exception as e:
        st.sidebar.error(f"Sandbox storage routing error: {e}")
    finally:
        conn.close()

# Load latest states from dbt layers
df_silver = load_silver_registry()
df_gold = load_gold_aggregates()

# =====================================================================
# SIDEBAR: Live Ingestion Sandbox
# =====================================================================
st.sidebar.header("📥 Live Data Ingestion Sandbox")
st.sidebar.markdown("Simulate an incoming medical record pipeline stream:")

with st.sidebar.form(key="sandbox_form", clear_on_submit=True):
    mock_ref = st.text_input("Source Reference ID", value="LIVE-EHR-884")
    unstructured_text = st.text_area("Unstructured Clinical Text Log", placeholder="Paste messy patient or clinical notes here...")
    submit_button = st.form_submit_button(label="Process & Stream to Medallion")

if submit_button and unstructured_text:
    with st.spinner("Extracting entities via AI Engine..."):
        parsed_report = extract_signals_with_ai(unstructured_text)
        
        if parsed_report:
            for ae in parsed_report.adverse_events:
                save_sandbox_entry_to_medallion(
                    mock_ref,
                    parsed_report.drug_name,
                    parsed_report.dosage,
                    ae.symptom,
                    ae.severity,
                    ae.resolved
                )
            st.sidebar.success(f"Ingested signals for {parsed_report.drug_name}!")
            # Re-query warehouse targets for updated visual elements
            df_silver = load_silver_registry()
            df_gold = load_gold_aggregates()
        else:
            st.sidebar.error("Failed to parse text payload.")

# =====================================================================
# MAIN DASHBOARD VISUALIZATION LAYER
# =====================================================================
if df_silver.empty:
    st.warning("⚠️ dbt Database layers appear empty or uncompiled. Run 'dbt run' in your terminal to initialize your production tables.")
else:
    # 1. High-Level KPI Summary Blocks (Computed directly from dbt Silver Table)
    total_signals = len(df_silver)
    unique_compounds = df_silver['drug_name'].nunique()
    severe_escalations = len(df_silver[df_silver['severity'] == 'Severe'])
    
    kpi1, kpi2, kpi3 = st.columns(3)
    kpi1.metric(label="🚨 Tracked Cleaned Signals (Silver)", value=total_signals)
    kpi2.metric(label="💊 Monitored Drug Compounds", value=unique_compounds)
    kpi3.metric(label="🔥 Severe Cases Escalated", value=severe_escalations)
        
    st.markdown("---")
    
    # 2. Analytics Visualizations (Leveraging the dbt Gold Aggregate View)
    chart_col1, chart_col2 = st.columns(2)
    
    with chart_col1:
        st.subheader("📊 Signal Accumulation by Drug Compound (Gold Layer)")
        if not df_gold.empty:
            drug_summary = df_gold.groupby('drug_name')['total_cases'].sum()
            st.bar_chart(drug_summary)
        else:
            st.info("Generating analytical graph structures...")
            
    with chart_col2:
        st.subheader("⚠️ Severity Matrix Distribution")
        severity_summary = df_silver['severity'].value_counts()
        st.bar_chart(severity_summary, color="#ff4b4b")
        
    st.markdown("---")
    
    # 3. Comprehensive Silver Registry Table
    st.subheader("🕵️ Live Safety Signal Registry (Silver Staging Layer)")
    st.markdown("Auditable, structured relational records parsed and flattened via dbt Core compilation models:")
    
    # Multi-select drug filter for executive visibility control
    selected_drugs = st.multiselect("Filter View by Compound:", options=df_silver['drug_name'].unique(), default=df_silver['drug_name'].unique())
    filtered_silver = df_silver[df_silver['drug_name'].isin(selected_drugs)]
    
    display_df = filtered_silver.copy()
    display_df.columns = [
        "Internal ID", "Source Ref", "Drug Name", "Dosage", 
        "Symptom Detected", "Severity Classification", "Resolved?", "Ingested At"
    ]
    st.dataframe(display_df, use_container_width=True, hide_index=True)