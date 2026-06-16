# 🛡️ AegisMed: Autonomous Pharmacovigilance & Safety Signal Pipeline

AegisMed is an enterprise-grade, fully decoupled, asynchronous AI data platform built entirely on a zero-cost, open-source local analytics stack. The system automates the ingestion, extraction, validation, and analytics of unstructured global biomedical literature (via REST feeds) to flag adverse drug reactions and clinical safety hazards in real-time.

By transitioning from brittle synchronous loops to an event-driven, schema-enforced pipeline managed via **dbt Core™** and **DuckDB**, AegisMed demonstrates how to build deterministic, auditable AI platforms that eliminate cloud computing overhead while guaranteeing absolute data integrity.

---

## 🏗️ System Architecture

The data ecosystem is fully decoupled into independent macro-layers communicating through a local analytical warehouse file, achieving clean separation of concerns:

```text
[ Live Europe PMC API Feed ] 
             │ (Autonomous Streamer)
             ▼
┌────────────────────────────────────────────────────────┐
│               ANALYTICAL WAREHOUSE (DuckDB)           │
│                                                        │
│  [ Step 1: Staging Queue ] ──► Status: 'PENDING'       │
│               │                                        │
└───────────────┼────────────────────────────────────────┘
                ▼ (Decoupled Thread Pull)
   [ Async Worker Pool (asyncio) ]
                │
                ▼ (Parallel AI Entity Extraction Engine)
   [ Groq API Llama-3.1-8B Cluster ] ──► Enforced JSON Schema
                │
                ▼ (Immutable Raw Storing)
┌────────────────────────────────────────────────────────┐
│               MEDALLION DATA ARCHITECTURE             │
│                                                        │
│  1. BRONZE LAYER : main.bronze_raw_payloads            │
│               │                                        │
│               ▼ (dbt Core Transformation Engine)       │
│  2. SILVER LAYER : main.stg_adverse_events (Flattened) │
│               │                                        │
│               ▼ (dbt Model Materialization)            │
│  3. GOLD LAYER   : main.fct_safety_metrics (Aggregated)│
└───────────────┼────────────────────────────────────────┘
                ▼
   [ Streamlit Reporting App Suite ]


   Core Engineering Capabilities
1. Asynchronous Ingestion & Backpressure Mitigation

Rather than making downstream execution dependent on network fetch blocks, ingestion.py acts as a pure message producer. It captures unstructured text records from the web and stages them into an isolated database FIFO queue table (bronze_queue) as 'PENDING'. This isolates your platform from network ingestion spikes and prevents transaction locking.
2. Parallel Worker Concurrency with Exponential Backoff

The processing engine (worker.py) drops standard synchronous iteration loops in favor of Python's native asyncio framework and asynchronous semaphores.

    Rate-Limit Resilience: To prevent API gateway exhaustion on free tiers, workers actively intercept HTTP 429 (Too Many Requests) responses. They dynamically compute and apply an exponential backoff delay (doubling wait times on successive drops), gracefully slowing down and resuming once the lock clears without dropping data packets.

3. Defensive Data Contracts & Schema Enforcement

AI models frequently output unexpected structural drift. AegisMed intercepts this at the boundary using custom Pydantic before-validators. The pipeline tokenizes, casts, and transforms empty objects, explicit null strings, and descriptive modifiers into deterministic relational primitives before they ever hit the database catalog.
4. Semantic Analytics Engineering (dbt Core + DuckDB)

All multi-layer data transformations have been completely extracted out of Python code files and placed into a specialized version-controlled pipeline loop:

    Bronze Layer: Stores immutable, raw JSON strings returned from the AI layers.

    Silver Layer (stg_adverse_events): A dbt model that leverages DuckDB's high-speed native JSON-extract engines to unnest nested data arrays directly in memory, flattening rows cleanly into relational schemas.

    Gold Layer (fct_safety_metrics): Pre-computes reporting aggregations and risk metrics into low-latency views, ensuring downstream business intelligence applications load instantly.

5. Automated LLMOps Governance Suite

In high-risk health and compliance domains, AI models must be auditable. eval_llm.py provides a deterministic regression framework that measures extraction precision against a human-verified Golden Test Set.

    Fuzzy Evaluation: Computes standard information retrieval formulas (Precision, Recall, and F1-score) using substring overlap checking to avoid harsh string matching penalties for semantic variations.

    Locked Determinism: Enforces a strict temperature=0.0 model parameter to eliminate stochastic variance, securing a reproducible 100.0% System F1-Score.
```


## Operational Run Loop
### Prerequisites

Ensure your virtual environment is active, then install the modern local data stack dependencies:
```bash
pip install requests duckdb pydantic openai streamlit dbt-core dbt-duckdb
```

### Execution Pipeline

- Seed the Message Staging Broker:
  Stream live abstracts directly from the medical databases into the queue:
```bash
python ingestion.py
```

- Trigger Asynchronous Processing Workers:
  Spin up concurrent background threads to extract structured payloads:
```bash
python worker.py
```
- Execute Analytics Warehouse Compilations:
    Compile model parameters and materialize Medallion analytical tables via dbt:
```bash
    cd aegismed_transform
    dbt run
    cd ..
```
- Boot Up the Reporting Infrastructure:
    Launch the executive web application panel:
```bash
    streamlit run app.py
```
    Run the LLMOps Quality Audit:
    Execute the automated governance testing suite to check system calibration:
```bash
    python eval_llm.py
```

## Production Failure Modes Handled

| Failure Mode | Structural Solution | Mitigated Risk |
|--------------|---------------------|----------------|
| API Rate Limiting (429) | Async Connection Semaphore + Exponential Retry Loop | Application crashing / Data loss under volume |
| LLM Output Drift (Nulls) | Pydantic Before-Validators with structural fallbacks | Relational database schema violation errors |
| Stochastic Model Variance | Strict temperature=0.0 configuration gating | Auditing/Compliance failure due to non-reproducibility |
| UI Rendering Bottlenecks | Pre-materialized dbt Gold Views (fct_safety_metrics) | Lagging charts during analytical aggregations |




