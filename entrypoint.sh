#!/bin/bash
set -e  # Exit instantly if any internal script throws an error

echo "📥 Step 1: Seeding Local Staging Message Queue via Europe PMC API..."
python ingestion.py

echo "🔄 Step 2: Running Concurrent Async Worker Pool Extraction..."
python worker.py

echo "📊 Step 3: Compiling Warehouse Models & Materializing dbt Medallion Layers..."
cd aegismed_transform
dbt run --profiles-dir .
cd ..

echo "🚀 Step 4: Launching Executive Streamlit Application Suite..."
streamlit run app.py --server.port=8501 --server.address=0.0.0.0