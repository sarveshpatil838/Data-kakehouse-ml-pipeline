{{ config(materialized='table') }}
SELECT
    fiscal_month, region, deal_size_segment, team_name,
    COUNT(DISTINCT opportunity_id) AS total_opportunities,
    SUM(deal_won_flag) AS deals_won,
    SUM(deal_lost_flag) AS deals_lost,
    SUM(won_revenue) AS total_won_revenue,
    AVG(deal_value) AS avg_deal_value,
    ROUND(100.0 * SUM(deal_won_flag) / NULLIF(COUNT(DISTINCT opportunity_id), 0), 2) AS win_rate_pct
FROM {{ ref('fct_opportunities') }}
GROUP BY 1, 2, 3, 4 ORDER BY 1 DESC
