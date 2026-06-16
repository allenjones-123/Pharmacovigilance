import os
import duckdb
import logging
import asyncio
from openai import AsyncOpenAI
from pipeline import PharmacovigilanceReport

logging.basicConfig(level=logging.INFO, format='%(asctime)s - [%(levelname)s] - %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

# Instantiate the asynchronous OpenAI client wrapper
aclient = AsyncOpenAI(
    base_url="https://api.groq.com/openai/v1",
    api_key=os.environ.get("GROQ_API_KEY", "MOCK_KEY")
)

async def process_task_with_backoff(task_id: int, source_ref: str, text: str, semaphore: asyncio.Semaphore):
    """Processes a single extraction task using asynchronous concurrent calls with exponential backoff retry safety rules."""
    async with semaphore:  # Limits our maximum concurrent connection pool size
        attempt = 0
        backoff_delay = 2  # Starting delay in seconds
        max_attempts = 4
        
        system_instruction = (
            "You are a specialized Pharmacovigilance extraction algorithm.\n"
            "Analyze the user text and output a valid JSON object matching this EXACT key structure:\n\n"
            "{\n"
            '  "drug_name": "string",\n'
            '  "dosage": "string or null",\n'
            '  "adverse_events": [{"symptom": "string", "severity": "Mild, Moderate, or Severe", "resolved": true or false}]\n'
            "}\n\n"
            "Output raw JSON only without conversational fluff."
        )
        
        # Connect to individual isolation layers inside the database per concurrent worker task
        conn = duckdb.connect('data/aegis.db')
        conn.execute("UPDATE bronze_queue SET queue_status = 'PROCESSING' WHERE task_id = ?", (task_id,))
        conn.close()

        while attempt < max_attempts:
            try:
                logging.info(f"🔄 [Task {task_id}] Submitting async execution request to Groq API (Attempt {attempt+1})...")
                
                completion = await aclient.chat.completions.create(
                    model="llama-3.1-8b-instant",
                    messages=[
                        {"role": "system", "content": system_instruction},
                        {"role": "user", "content": text}
                    ],
                    response_format={"type": "json_object"}
                )
                
                # Parse and validate the response against our Pydantic data pipeline engine rules
                parsed_report = PharmacovigilanceReport.model_validate_json(completion.choices[0].message.content)
                
                # If extraction was successful, commit data to Silver relational tables
                conn = duckdb.connect('data/aegis.db')
                
                # Write to raw payload store (Bronze payload)
                conn.execute("""
                    INSERT INTO bronze_raw_payloads (source_ref, raw_json_content)
                    VALUES (?, ?)
                """, (source_ref, completion.choices[0].message.content))
                
                # Map entries down to Silver Relational Tables
                for ae in parsed_report.adverse_events:
                    conn.execute("""
                        INSERT OR IGNORE INTO silver_adverse_events (source_ref, drug_name, dosage, symptom, severity, resolved)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, (source_ref, parsed_report.drug_name, parsed_report.dosage, ae.symptom, ae.severity, ae.resolved))
                
                # Mark queue task complete
                conn.execute("UPDATE bronze_queue SET queue_status = 'COMPLETED' WHERE task_id = ?", (task_id,))
                conn.close()
                logging.info(f"✅ [Task {task_id}] Successfully extracted and committed signals to Medallion layers.")
                return # Task complete, break loop

            except Exception as err:
                if "429" in str(err):
                    attempt += 1
                    logging.warning(f"⚠️ [Task {task_id}] Hit API rate limits (429). Applying exponential backoff delay of {backoff_delay}s...")
                    await asyncio.sleep(backoff_delay)
                    backoff_delay *= 2  # Double the backoff sleep duration for next loop layer
                else:
                    logging.error(f"❌ [Task {task_id}] Unrecoverable failure occurred during extraction cycle: {err}")
                    conn = duckdb.connect('data/aegis.db')
                    conn.execute("UPDATE bronze_queue SET queue_status = 'FAILED' WHERE task_id = ?", (task_id,))
                    conn.close()
                    return

        logging.error(f"🛑 [Task {task_id}] Exhausted all max backoff retry sequences. Task failed.")

async def run_async_worker_pool():
    """Main execution supervisor. Pulls PENDING tasks from the queue and fires concurrent execution threads."""
    conn = duckdb.connect('data/aegis.db')
    
    # Verify downstream tables exist
    conn.execute("CREATE SEQUENCE IF NOT EXISTS seq_signal_id;")
    conn.execute("CREATE TABLE IF NOT EXISTS bronze_raw_payloads (payload_id INTEGER PRIMARY KEY DEFAULT nextval('seq_signal_id'), source_ref VARCHAR, raw_json_content VARCHAR, ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);")
    conn.execute("CREATE TABLE IF NOT EXISTS silver_adverse_events (event_id INTEGER PRIMARY KEY DEFAULT nextval('seq_signal_id'), source_ref VARCHAR, drug_name VARCHAR, dosage VARCHAR, symptom VARCHAR, severity VARCHAR, resolved BOOLEAN, processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, UNIQUE(source_ref, symptom));")
    
    # Query all records currently sleeping in PENDING status
    pending_tasks = conn.execute("SELECT task_id, source_ref, raw_text FROM bronze_queue WHERE queue_status = 'PENDING'").fetchall()
    conn.close()
    
    if not pending_tasks:
        logging.info("😴 Message Queue empty. Zero PENDING tasks found. Worker entering standby.")
        return

    logging.info(f"🚀 Found {len(pending_tasks)} PENDING tasks inside the queue. Initializing Async Connection Pool...")
    
    # Limit our concurrent requests to 3 at a time to prevent blasting our free API limit threshold entirely
    semaphore = asyncio.Semaphore(3)
    
    # Gather and pack all tasks to run concurrently in background execution loops
    async_tasks = [
        process_task_with_backoff(task[0], task[1], task[2], semaphore)
        for task in pending_tasks
    ]
    
    # Execute everything simultaneously
    await asyncio.gather(*async_tasks)
    logging.info("✅ All tasks in current batch cycle have finished executing.")

if __name__ == "__main__":
    # Start the event loop processor from scratch
    asyncio.run(run_async_worker_pool())