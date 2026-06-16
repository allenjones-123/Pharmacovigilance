{{ config(materialized='table') }}

with raw_source as (
    select * from {{ source('aegis_backend', 'bronze_raw_payloads') }}
)

select
    payload_id as internal_id,
    source_ref,
    -- Extract top-level elements from the json string stored by our workers
    json_extract_string(raw_json_content, '$.drug_name') as drug_name,
    json_extract_string(raw_json_content, '$.dosage') as dosage,
    
    -- Extract the nested array elements safely
    json_extract_string(unnested_events.value, '$.symptom') as symptom,
    json_extract_string(unnested_events.value, '$.severity') as severity,
    json_extract_string(unnested_events.value, '$.resolved')::boolean as resolved,
    ingested_at
from raw_source,
-- FIX: Correct DuckDB unnest syntax -> alias the table and column as unnested_events(value)
unnest(json_transform(json_extract(raw_json_content, '$.adverse_events'), '["JSON"]')) as unnested_events(value)