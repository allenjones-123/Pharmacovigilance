{{ config(materialized='view') }}

with silver_data as (
    select * from {{ ref('stg_adverse_events') }}
)

select 
    drug_name,
    severity,
    count(*) as total_cases,
    count(case when resolved = false then 1 end) as active_escalations
from silver_data
group by drug_name, severity