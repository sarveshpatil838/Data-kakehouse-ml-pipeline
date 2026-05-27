-- Staging model: sales opportunities
-- Cleanses and standardises raw Silver layer data from Redshift external table

{{ config(
    materialized='incremental',
    unique_key='opportunity_id',
    on_schema_change='append_new_columns',
    incremental_strategy='merge'
) }}

WITH source AS (
    SELECT * FROM {{ source('silver', 'sales_opportunities') }}
    {% if is_incremental() %}
    WHERE event_ts > (SELECT MAX(event_ts) FROM {{ this }})
    {% endif %}
),

renamed AS (
    SELECT
        opportunity_id,
        event_id,
        event_type,
        account_name,
        NULLIF(TRIM(account_name), '')              AS account_name_clean,
        deal_value,
        stage,
        owner_id,
        region,
        event_ts,
        year,
        month,
        day,
        _processed_at,
        _pipeline_version,

        -- Derived columns
        CASE
            WHEN stage IN ('Closed Won')  THEN 'Won'
            WHEN stage IN ('Closed Lost') THEN 'Lost'
            ELSE 'Open'
        END                                         AS outcome,

        CASE
            WHEN deal_value >= 100000 THEN 'Enterprise'
            WHEN deal_value >= 25000  THEN 'Mid-Market'
            ELSE 'SMB'
        END                                         AS deal_size_segment,

        DATE_TRUNC('month', event_ts)               AS fiscal_month

    FROM source
)

SELECT * FROM renamed
