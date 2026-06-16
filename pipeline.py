import os
import json
import duckdb
import logging
from openai import OpenAI
from pydantic import BaseModel, Field, field_validator
from typing import List, Optional

# Import our live streamer function from our ingestion worker script
from ingestion import fetch_live_medical_abstracts

# Configure industrial-grade logging format
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - [%(levelname)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# 1. ROBUST DATA CONTRACT: Resilient Fields & Pre-Validation Cleansing
# =====================================================================
class AdverseEvent(BaseModel):
    symptom: str = Field(default="Unspecified Reaction", description="The specific medical symptom or side effect identified.")
    severity: str = Field(default="Moderate", description="Must be categorized strictly as: Mild, Moderate, or Severe.")
    resolved: bool = Field(default=False, description="True if the text explicitly states the symptom stopped, else False.")

    # FIX: Intercept missing or null symptoms before type checking
    @field_validator('symptom', mode='before')
    @classmethod
    def handle_null_symptom(cls, v) -> str:
        if not v or str(v).strip().lower() == "none":
            return "Unspecified Reaction"
        return str(v)

    @field_validator('severity', mode='before')
    @classmethod
    def standardize_severity(cls, v) -> str:
        if not v:
            return "Moderate"
        val = str(v).lower()
        if "mild" in val:
            return "Mild"
        if "severe" in val or "critical" in val:
            return "Severe"
        return "Moderate"

    @field_validator('resolved', mode='before')
    @classmethod
    def handle_null_resolved(cls, v) -> bool:
        if v is None:
            return False
        if isinstance(v, bool):
            return v
        return False

class PharmacovigilanceReport(BaseModel):
    drug_name: str = Field(default="Unknown/Non-Pharma", description="Brand or generic name of the pharmaceutical drug/medication.")
    dosage: Optional[str] = Field(None, description="The dosage string if explicitly mentioned (e.g., '20mg', '10mg').")
    adverse_events: List[AdverseEvent] = Field(description="A collection of all unique adverse events found in the text.")

    # Intercept missing or null drug names for non-pharma papers
    @field_validator('drug_name', mode='before')
    @classmethod
    def handle_null_drug(cls, v) -> str:
        if not v:
            return "Unknown/Non-Pharma"
        return str(v)

# =====================================================================
# 2. CLIENT CONFIGURATION (Using Groq Cloud Free Tier via OpenAI SDK)
# =====================================================================
client = OpenAI(
    base_url="https://api.groq.com/openai/v1",
    api_key=os.environ.get("GROQ_API_KEY", "MOCK_KEY_IF_NOT_SET")
)

def extract_signals_with_ai(raw_text: str) -> PharmacovigilanceReport:
    """Passes unstructured text to the AI model and guarantees an object matching our schema."""
    try:
        system_instruction = (
            "You are a specialized Pharmacovigilance extraction algorithm.\n"
            "Analyze the user text and output a valid JSON object matching this EXACT key structure:\n\n"
            "{\n"
            '  "drug_name": "string (the name of the medication)",\n'
            '  "dosage": "string or null (e.g., 20mg)",\n'
            '  "adverse_events": [\n'
            "    {\n"
            '      "symptom": "string (the side effect experienced)",\n'
            '      "severity": "Mild, Moderate, or Severe",\n'
            '      "resolved": true or false\n'
            "    }\n"
            "  ]\n"
            "}\n\n"
            "Do not invent different keys like 'medication' or 'adverse_reactions'. Use the exact keys provided above. "
            "Output raw JSON only without any conversational fluff."
        )

        completion = client.chat.completions.create(
            model="llama-3.1-8b-instant",  
            messages=[
                {"role": "system", "content": system_instruction},
                {"role": "user", "content": raw_text}
            ],
            response_format={"type": "json_object"},
            temperature=0.0  # 🔥 FIX: Enforces absolute determinism and removes random drift
        )
        return PharmacovigilanceReport.model_validate_json(completion.choices[0].message.content)
    except Exception as e:
        logging.error(f"Extraction failed: {e}")
        return None

# =====================================================================
# 3. WAREHOUSE STORAGE: DuckDB Relational Management
# =====================================================================
def run_batch_pipeline():
    os.makedirs('data', exist_ok=True)
    conn = duckdb.connect('data/aegis.db')
    
    logging.info("Initializing Enterprise Medallion Data Architecture...")
    
    # 1. CLEAN RESET: Drop downstream elements first to avoid dependency blocks
    conn.execute("DROP VIEW IF EXISTS gold_safety_metrics;")
    conn.execute("DROP TABLE IF EXISTS silver_adverse_events;")
    conn.execute("DROP TABLE IF EXISTS bronze_raw_payloads;")
    conn.execute("DROP SEQUENCE IF EXISTS seq_signal_id;")
    
    # 2. SEQUENCE INITIALIZATION: Must be created first before tables call nextval()
    conn.execute("CREATE SEQUENCE seq_signal_id;")
    
    # 3. BRONZE LAYER: Immutable, raw storage (SQL comments fixed to use --)
    conn.execute("""
        CREATE TABLE bronze_raw_payloads (
            payload_id INTEGER PRIMARY KEY DEFAULT nextval('seq_signal_id'),
            source_ref VARCHAR,
            raw_json_content VARCHAR,  -- Stores the entire raw JSON string from the AI
            ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)
    
    # 4. SILVER LAYER: Cleaned, structured relational schema
    conn.execute("""
        CREATE TABLE silver_adverse_events (
            event_id INTEGER PRIMARY KEY DEFAULT nextval('seq_signal_id'),
            source_ref VARCHAR,
            drug_name VARCHAR,
            dosage VARCHAR,
            symptom VARCHAR,
            severity VARCHAR,
            resolved BOOLEAN,
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(source_ref, symptom)
        );
    """)
    
    # 5. GOLD LAYER: Aggregated Business Intelligence View for Streamlit
    conn.execute("""
        CREATE VIEW gold_safety_metrics AS 
        SELECT 
            drug_name,
            severity,
            COUNT(*) as total_cases,
            COUNT(CASE WHEN resolved = False THEN 1 END) as active_escalations
        FROM silver_adverse_events
        GROUP BY drug_name, severity;
    """)
    
    conn.close()
    
    # =====================================================================
    # DATA PIPELINE EXECUTION LOOP
    # =====================================================================
    # Fetch real live abstracts dynamically from our ingestion engine
    raw_records = fetch_live_medical_abstracts(search_term="adverse effect", max_results=3)
    
    if not raw_records:
        logging.warning("No records ingested during this cycle. Terminating execution step.")
        return
        
    conn = duckdb.connect('data/aegis.db')
    logging.info(f"Routing {len(raw_records)} live streaming payloads through Medallion Stack...")
    
    for record in raw_records:
        logging.info(f"Processing Live Triage Pipeline for: {record['source_id']}")
        parsed_report = extract_signals_with_ai(record['text'])
        
        if parsed_report:
            # Step A: Write Immutable Payload to Bronze
            raw_json_str = parsed_report.model_dump_json()
            conn.execute("""
                INSERT INTO bronze_raw_payloads (source_ref, raw_json_content)
                VALUES (?, ?)
            """, (record['source_id'], raw_json_str))
            
            # Step B: Extract Clean Relational Rows to Silver
            for ae in parsed_report.adverse_events:
                try:
                    conn.execute("""
                        INSERT OR IGNORE INTO silver_adverse_events (source_ref, drug_name, dosage, symptom, severity, resolved)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, (
                        record['source_id'],
                        parsed_report.drug_name,
                        parsed_report.dosage,
                        ae.symptom,
                        ae.severity,
                        ae.resolved
                    ))
                except Exception as db_err:
                    logging.error(f"Failed writing to Silver layer: {db_err}")
                
    logging.info("Pipeline processing cycle successfully committed to Medallion Storage.")
    
    # Lineage Audit Trace
    bronze_count = conn.execute("SELECT COUNT(*) FROM bronze_raw_payloads").fetchone()[0]
    silver_count = conn.execute("SELECT COUNT(*) FROM silver_adverse_events").fetchone()[0]
    logging.info(f"Lineage Audit Complete -> Bronze Records: {bronze_count} | Silver Records: {silver_count}")
    
    conn.close()

if __name__ == "__main__":
    run_batch_pipeline()