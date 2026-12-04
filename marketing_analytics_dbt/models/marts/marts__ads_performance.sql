{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by = ['ad_date']
    )
}}

--Implemnent incremental strategy of 3 days callback to ensure that we are capturing any 
--late arriving data for the last 3 days. This is done to ensure that we are not missing 
--any data due to delays in data processing or ingestion.

WITH facebook_ads_stat AS (
    SELECT *
    FROM {{ ref('int_facebook__ads_stat') }}
    {% if is_incremental() %}
        WHERE ad_date >= DATEADD(day, -3, (SELECT MAX(ad_date) FROM {{ this }}))
    {% endif %}
),

facebook_ads_enriched AS (
    SELECT *
    FROM {{ ref('int_facebook__ads_enriched') }}
),


snapchat_ads_stat AS (
    SELECT *
    FROM {{ ref('int_snapchat__ads_stats') }}
      {% if is_incremental() %}
        WHERE ad_date >= DATEADD(day, -3, (SELECT MAX(ad_date) FROM {{ this }}))
    {% endif %}
),

snapchat_ads_enriched AS (
    SELECT *
    FROM {{ ref('int_snapchat__ads_enriched') }}
),

--Joining the intermediate models for facebook to extract currency and campaign name for each ad performance record. 
--This is done to ensure that the facts table has all the necessary descriptive fields for analysis.

facebook_joins AS (
    SELECT 
        --PK
        fas.ads_stat_sk AS ads_stat_sk,
        fas.ad_id AS ad_id,
        fas.account_id AS account_id,

         --needed to calaculate metrics at the campaign level
        fae.campaign_name AS campaign_name,
        
        -- Metrics
        fas.spend AS spend,
        fas.impressions AS impressions,
        fas.clicks AS clicks,

        -- Dimensions
        fae.currency AS currency,
        'N/A' AS country, -- Country is not available in the facebook ads enriched model, so we are setting it to N/A
        fas.ad_date AS ad_date, 
        fas.data_source AS data_source
    FROM facebook_ads_stat AS fas
    LEFT JOIN facebook_ads_enriched AS fae
        ON fas.ad_id = fae.ad_id
),

--Joining the intermediate models for snapchat to extract campaign name for each ad performance record. 
--This is done to ensure that the facts table has all the necessary descriptive fields for analysis.

snapchat_joins AS (
    SELECT 
        --PK
        sas.ads_stat_sk AS ads_stat_sk,
        sas.ad_id AS ad_id,
        sae.account_id AS account_id,

         --needed to calaculate metrics at the campaign and currency level
        sae.campaign_name AS campaign_name,

        -- Metrics
        sas.spend AS spend,
        sas.impressions AS impressions,
        sas.clicks AS clicks,

        -- Dimensions
        sas.currency AS currency,
        sas.country AS country,
        sas.ad_date AS ad_date, 
        sas.data_source AS data_source
    FROM snapchat_ads_stat AS sas
    LEFT JOIN snapchat_ads_enriched AS sae
        ON sas.ad_id = sae.ad_id
), 

--Joining the facebook and snapchat facts tables to create a combined facts table for ad performance 
--metrics across both platforms.

-- Grain: One row per ad_id, ad_date, and country. This ensures that we have a unique record for each 
-- ad's performance metrics on a given date and country, allowing for accurate analysis and reporting.


combined AS (
    SELECT * FROM facebook_joins
    UNION ALL
    SELECT * FROM snapchat_joins
)

-- Final facts table for ad performance metrics across Facebook and Snapchat
SELECT 
    *
FROM combined
