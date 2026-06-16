import os
import duckdb
import logging
import requests
from typing import List, Dict

logging.basicConfig(level=logging.INFO, format='%(asctime)s - [%(levelname)s] - %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

def fetch_live_medical_abstracts(search_term: str = "adverse effect", max_results: int = 5) -> List[Dict[str, str]]:
    base_url = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
    query_params = {"query": f'"{search_term}"', "format": "json", "pageSize": max_results, "resultType": "core"}
    
    try:
        response = requests.get(base_url, params=query_params, timeout=10)
        response.raise_for_status()
        results = response.json().get("resultList", {}).get("result", [])
        
        streamed_records = []
        for index, article in enumerate(results):
            source_id = article.get("id", f"PMC-GEN-{index}")
            abstract_text = article.get("abstractText", "")
            title = article.get("title", "")
            
            if abstract_text:
                streamed_records.append({
                    "source_id": f"PMC-{source_id}",
                    "text": f"Title: {title} | Abstract: {abstract_text}"
                })
        return streamed_records
    except Exception as e:
        logging.error(f"Network ingestion failed: {e}")
        return []

def stream_to_bronze_queue():
    """Fetches live abstracts and appends them to a staging queue table inside DuckDB."""
    os.makedirs('data', exist_ok=True)
    conn = duckdb.connect('data/aegis.db')
    
    logging.info("Initializing Local Database Message Queue Schema...")
    
    # Define sequence first
    conn.execute("CREATE SEQUENCE IF NOT EXISTS seq_queue_id;")
    
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bronze_queue (
            task_id INTEGER PRIMARY KEY DEFAULT nextval('seq_queue_id'),
            source_ref VARCHAR UNIQUE,
            raw_text VARCHAR,
            queue_status VARCHAR DEFAULT 'PENDING',  -- PENDING, PROCESSING, COMPLETED, FAILED
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)
    
    # Ingest data points from the web
    raw_records = fetch_live_medical_abstracts(search_term="adverse effect", max_results=5)
    
    logging.info(f"Staging {len(raw_records)} live items into the message broker queue...")
    
    for record in raw_records:
        # INSERT OR IGNORE guarantees we never process duplicate source references
        conn.execute("""
            INSERT OR IGNORE INTO bronze_queue (source_ref, raw_text, queue_status)
            VALUES (?, ?, 'PENDING')
        """, (record['source_id'], record['text']))
        
    # FIX: Query the queue state directly to find out exactly how many PENDING tasks are waiting
    staged_count = conn.execute("SELECT COUNT(*) FROM bronze_queue WHERE queue_status = 'PENDING'").fetchone()[0]
            
    logging.info(f"Queue Sync Complete. Staged {staged_count} total tasks for async worker allocation.")
    conn.close()

if __name__ == "__main__":
    stream_to_bronze_queue()