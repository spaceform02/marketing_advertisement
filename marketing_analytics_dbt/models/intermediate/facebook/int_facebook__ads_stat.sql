--deduplicate rows based on ad_id, account_id, and ad_date, keeping the most recent record based on loaded_at timestamp
WITH ads_stat AS (
    SELECT 
        *
    FROM {{ ref('stg_facebook__ads_stats') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ad_id, account_id, ad_date 
        ORDER BY loaded_at DESC) = 1
),

--Grain: One row per ad_id and ad_date. This ensures that we have a unique record for each
--ad's performance metrics on a given date.

--removing nulls and replacing with 0 for metrics
transformed AS (
    SELECT
        --PK
        {{ dbt_utils.generate_surrogate_key(['ad_id', 'account_id', 'ad_date']) }} AS ads_stat_sk,
        ad_id,

        --FK
        account_id,

        --Metrics
        COALESCE(ad_spend, 0.00) AS spend,
        COALESCE(ad_impressions, 0) AS impressions,
        COALESCE(ad_clicks, 0) AS clicks,

        --Dimensions
        ad_date,
        'facebook_ads' AS data_source
    FROM ads_stat
)

--Final Intermediate model for Facebook Ads Stats with cleaned metrics
SELECT 
    *
FROM transformed

    

