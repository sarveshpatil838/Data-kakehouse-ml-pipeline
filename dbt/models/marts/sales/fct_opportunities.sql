{{ config(materialized='table', sort='fiscal_month', dist='owner_id') }}

WITH opportunities AS (SELECT * FROM {{ ref('stg_sales_opportunities') }}),
owners AS (SELECT * FROM {{ ref('dim_sales_reps') }}),
final AS (
    SELECT
        o.opportunity_id,
        o.account_name_clean AS account_name,
        o.deal_value, o.deal_size_segment, o.stage, o.outcome, o.region, o.fiscal_month, o.event_ts,
        r.rep_name, r.team_name, r.manager_name,
        CASE WHEN o.outcome = 'Won' THEN o.deal_value ELSE 0 END AS won_revenue,
        CASE WHEN o.outcome = 'Won' THEN 1 ELSE 0 END AS deal_won_flag,
        CASE WHEN o.outcome = 'Lost' THEN 1 ELSE 0 END AS deal_lost_flag,
        o._processed_at, CURRENT_TIMESTAMP AS dbt_updated_at
    FROM opportunities o LEFT JOIN owners r ON o.owner_id = r.owner_id
)
SELECT * FROM final
