# Production-Grade Cross-Platform Marketing Data Platform
> **Google Drive (Excel) → Airbyte → Databricks (Medallion) → dbt → Airflow → CI/CD → Power BI & AI Agents**

[![dbt](https://img.shields.io/badge/dbt-Databricks-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Apache Airflow](https://img.shields.io/badge/Orchestration-Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Databricks](https://img.shields.io/badge/Lakehouse-Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Docker](https://img.shields.io/badge/Container-Docker-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![GitHub Actions](https://img.shields.io/badge/CI%2FCD-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Power BI](https://img.shields.io/badge/BI-Power%20BI-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

---

## Table of Contents
- [1. Business Problem](#1-business-problem)
- [2. Project Goal](#2-project-goal)
- [3. Tech Stack](#3-tech-stack)
- [4. Data Architecture](#4-data-architecture)
- [5. Data Sources & Description](#5-data-sources--description)
- [6. Medallion Layers — stg / int / mart](#6-medallion-layers--stg--int--mart)
- [7. Models, Macros & Packages](#7-models-macros--packages)
- [8. Data Quality & Tests](#8-data-quality--tests)
- [9. Orchestration — Airflow](#9-orchestration--airflow)
- [10. Idempotency, Backfill & Retries](#10-idempotency-backfill--retries)
- [11. Environment — Dev vs Prod](#11-environment--dev-vs-prod)
- [12. CI/CD — GitHub Actions + Docker](#12-cicd--github-actions--docker)
- [13. How to Reproduce (Setup)](#13-how-to-reproduce-setup)
- [14. Security & Secrets](#14-security--secrets)
- [15. Repository Structure](#15-repository-structure)
- [16. Key Learning](#16-key-learning)
- [17. Author](#17-author)

---

## 1. Business Problem
The Marketing department runs paid advertising campaigns across **Facebook Ads** and **Snapchat Ads** and regularly needs to evaluate spend, impressions, clicks, performance trends over time, and cross-platform differences. Currently, marketers log into each ad platform individually and export campaign data into Excel spreadsheets for manual consolidation, creating five core bottlenecks:

* **Time-consuming analysis:** Marketers spend significant manual effort pulling exports from separate platforms and combining spreadsheets.
* **No unified view:** Facebook and Snapchat structure and name their advertising data differently, making apples-to-apples cross-platform comparison difficult.
* **Limited accessibility:** Campaign data remains siloed within the Marketing team rather than accessible across the organisation.
* **Poor reusability:** Other teams cannot easily reuse the advertising data for downstream reporting or analytical workflows.
* **Limited data governance and visibility:** There is no centralized data model, documentation, lineage, or automated data quality monitoring.


---

## 2. Project Goal
Build a small, production-grade **Marketing Data Platform** that ingests raw Facebook Ads and Snapchat Ads data from Google Drive into Databricks, transforms and tests it using dbt, orchestrates execution with Apache Airflow, and delivers a reusable analytical data product consumable across SQL/Databricks, Power BI, analytics workflows.

Specifically, the unified data model enables both technical and non-technical users to answer key business questions directly:
* How much did we spend on Facebook compared with Snapchat?
* How many impressions did each platform generate, and how many clicks did each campaign generate?
* What are the cost per click (CPC) and cost per 1,000 impressions (CPM)?
* How does campaign performance change over time, and which campaigns drive the most impressions and clicks?
* How does advertising performance differ across platforms?

---

## 3. Tech Stack

| Layer | Technology | Role in Pipeline |
| :--- | :--- | :--- |
| **Source & Ingestion** | Google Drive (Excel) + **Airbyte** | Extracts raw Facebook Ads and Snapchat Ads spreadsheet exports from Google Drive and loads them into Databricks. |
| **Lakehouse / Warehouse** | **Databricks** | Stores raw ingested tables and serves the layered Medallion schemas (`stg`, `int`, `mart`) via SQL Warehouses. |
| **Transformation & Modeling** | **dbt** (`dbt-databricks`) + **uv** | Builds modular SQL transformations, custom macros (`generate_schema_name`), and standardized mart models (`marketing_analytics_dbt/`). |
| **Data Quality & Observability** | **dbt Tests** + **Elementary** | Enforces schema and data contracts (`not_null`, `unique`, `relationships`) and generates lineage and health reports (`edr_target/`). |
| **Orchestration** | **Apache Airflow** (`DockerOperator`) | Schedules and runs containerized dbt workloads (`airflow/dags/project_dag.py`) without hardcoding credentials. |
| **Containerization** | **Docker** & **Docker Compose** | Packages isolated Airflow (`Dockerfile.airflow`) and dbt (`Dockerfile.dbt`) runtime environments (`docker-compose.yaml`). |
| **CI/CD** | **GitHub Actions** | Automates CI validation on pull requests (`dbt_ci.yml`) and production deployments (`dbt_prod.yml`). |
| **BI & Consumption** | **Power BI**, Databricks SQL, AI Agents | Connects to curated mart tables for self-service dashboards, ad-hoc SQL queries, and natural-language analytics. |

---

## 4. Data Architecture

<img width="791" height="741" alt="marketing" src="https://github.com/user-attachments/assets/63a05d34-a287-40f2-9a5b-73f3b5d457dc" />


```text
┌────────────────────────────────────────────────────────────────────────────┐
│                           APACHE AIRFLOW (Orchestrator)                    │
│                                                                            │
│  ┌──────────────────┐  Airbyte Operator   ┌────────────────────────────────┐ │
│  │  Google Drive    │───(Triggers Sync)──►│            AIRBYTE             │ │
│  │  (Excel Exports) │                   │  Extracts & loads to Lakehouse │ │
│  └────────┬─────────┘                   └────────────────┬───────────────┘ │
│           │                                              │                 │
│           │                                      (Writes Raw Data)         │
│           │                                              ▼                 │
│           │                               ┌──────────────────────────────┐ │
│           │                               │          DATABRICKS          │ │
│           │                               │                              │ │
│  ┌────────▼─────────┐                     │  ┌──────┐    dbt     ┌─────┐ │ │
│  │  DockerOperator  │───(Executes SQL)───►│  │ Raw  │───────────►│ stg │ │ │
│  │  (dbt Container) │                     │  └──────┘  (Compute)   └──┬──┘ │ │
│  └──────────────────┘                     │                           ▼    │ │
│                                           │                     ┌─────┐  │ │
│                                           │                     │ int │  │ │
│                                           │                     └──┬──┘  │ │
│                                           │                        ▼     │ │
│                                           │                     ┌──────┐ │ │
│                                           │                     │ mart │ │ │
│                                           │                     └───┬──┘ │ │
│                                           └─────────────────────────┼────┘ │
└─────────────────────────────────────────────────────────────────────┼──────┘
                                                                      │
                                                                      ▼
                                                       ┌────────────────────────────┐
                                                       │ Power BI, SQL & AI Agents  │
                                                       └────────────────────────────┘
```

### Architectural Notes & Design Decisions
* **Orchestration via Airflow:** Apache Airflow coordinates the end-to-end pipeline—using an **Airbyte operator** (`AirbyteTriggerSyncOperator` + `AirbyteJobSensor`) to trigger and monitor ingestion of Google Drive Excel exports into Databricks (`Raw`), and a **`DockerOperator`** to run containerized **dbt** transformations (`stg` → `intermediate` → `mart`).
* **Where dbt Runs vs. Where Docker Runs:** **Docker** containerizes the Airflow and dbt execution environments, while **dbt** compiles SQL and executes transformations against **Databricks** SQL/compute resources—reading from `Raw` and materializing `stg`, `intermediate`, and `mart` models inside Databricks.
* **Serving Layer (`mart`):** Curated tables and marts in `mart` serve as the single consumption layer for **Power BI**, Databricks SQL queries, analytics workflows, and AI analytics agents.

---


## 5. Data Sources & Description
Raw paid advertising datasets for **Facebook Ads** and **Snapchat Ads** are synced from Google Drive into Databricks (`marketing_prod.raw`) via **Airbyte** using **Incremental | Append + Deduped** sync mode, with source freshness configured (`warn_after: 2 days`). Event timestamps are tracked across fact and dimension tables.

### Ingestion & Deduplication Behaviour (Airbyte)
* **Sync Mode (`Incremental | Append + Deduped`):** Airbyte incrementally pulls new/updated rows from Google Drive Excel sources, appends changes, and deduplicates records in the destination rather than doing a full overwrite every run.
* **Primary Key & Composite Grain Keys:** Tables with a single primary key deduplicate on that primary key, while tables without a single primary key deduplicate using a **3-column composite grain**—`facebook_ads_stat` on `(ad_id, account_id, ad_date)` and `snapchat_ads_stat` on `(ad_detail_id, ad_date, country)` to identify each record uniquely.

### Facebook Ads (`facebook_ads` — `marketing_prod.raw`)

| Source Table Name | Raw Identifier | Event Time | Grain & Key Columns |
| :--- | :--- | :--- | :--- |
| `ads_stats` | `ads_stats` | `ad_date` | Ad performance metrics (`ad_id`, `account_id`, `ad_spend`, `ad_impressions`, `ad_clicks`, `ad_date`) |
| `accounts` | `new_acccount_de_randomized` | `account_updated_at` | Account attributes (`account_id`, `account_name`, `ad_currency_code`, `account_created_at`, `account_updated_at`) |
| `adgroups` | `new_adgroup_de_randomized` | `ad_group_updated_at` | Ad group attributes (`ad_group_id`, `ad_group_name`, `ad_group_updated_at`) |
| `ads` | `new_ads_de_randomized` | `ad_updated_at` | Ad attributes & hierarchy links (`ad_id`, `campaign_id`, `ad_group_id`, `account_id`, `ad_name`, `ad_status`, `ad_updated_at`) |
| `campaigns` | `new_campaign_de_randomized` | `campaign_updated_at` | Campaign attributes (`campaign_id`, `campaign_name`, `campaign_updated_at`) |

### Snapchat Ads (`snapchat_ads` — `marketing_prod.raw`)

| Source Table Name | Raw Identifier | Event Time | Grain & Key Columns |
| :--- | :--- | :--- | :--- |
| `ads_stat` | `snapchat_ads_stats` | `ad_date` | Ad performance metrics & dimensions (`ad_detail_id`, `ad_currency_code`, `data_country`, `ad_spend`, `ad_impressions`, `ad_clicks`, `ad_date`, `date_src`) |
| `ads` | `snapchat_ads_ad_history_new_ad_names` | `ad_detail_updated_at` | Ad history attributes (`ad_id`, `ad_group_id`, `ad_name`, `ad_detail_updated_at`) |
| `adgroup` | `snapchat_ads_adgroup_history_new_ad_group_names` | `ad_group_updated_at` | Ad group history attributes (`surrogate_key`, `ad_group_id`, `campaign_id`, `ad_group_name`, `ad_group_updated_at`) |
| `campaign` | `snapchat_ads_campaign_history_new_campaign_names` | *(not set)* | Campaign history attributes (`campaign_id`, `account_id`, `campaign_name`) |
---

## 6. Medallion Layers — stg / int / mart

The pipeline follows a Medallion architecture in Databricks (`stg` → `int` → `mart`) configured in `dbt_project.yml`, progressively standardizing schemas, deduplicating incoming records, generating surrogate keys, and serving incremental and aggregated business models across **Facebook Ads** and **Snapchat Ads**.

| Layer | Schema | Materialization | Primary Responsibility |
| :--- | :--- | :--- | :--- |
| **Staging (`stg`)** | `staging` | `view` | Lightweight source standardization: trims whitespace, casts types (`TRY_CAST` / `CAST`), renames fields, and enforces source contracts without duplicating raw storage. |
| **Intermediate (`int`)** | `intermediate` | `table` | Deduplicates incoming staging records, generates deterministic surrogate keys (`ads_stat_sk`), coalesces null metrics, normalizes country codes, and enriches ad hierarchies. |
| **Marts (`mart`)** | `mart` | `incremental` (`insert_overwrite`) & `table` | Consolidates cross-platform fact tables (`marts__ads_performance` partitioned by `ad_date` with a 3-day lookback) and pre-aggregates campaign/platform KPIs. |
| **Observability** | `elementary` | `table` | Stores dbt run metadata, test results, and data quality telemetry managed by Elementary. |

### Staging (`models/staging/` — Materialized as `view`)
* **Facebook Staging (`models/staging/facebook/`):**
  * `stg_facebook__accounts` — Standardizes account identifiers (`account_id`), account names, account-level currency codes, and timestamps.
  * `stg_facebook__adgroups` — Standardizes ad group identifiers (`adgroup_id`), names, and update timestamps.
  * `stg_facebook__ads` — Standardizes ad identifiers (`ad_id`), foreign keys (`campaign_id`, `adgroup_id`, `account_id`), names, statuses (`ACTIVE`, `PAUSED`, `ARCHIVED`, `DELETED`), and update timestamps.
  * `stg_facebook__campaigns` — Standardizes campaign identifiers (`campaign_id`), names, and update timestamps.
  * `stg_facebook__ads_stats` — Standardizes daily performance metrics (`ad_spend`, `ad_impressions`, `ad_clicks`) and keys (`ad_id`, `account_id`, `ad_date`) using `TRY_CAST`.
* **Snapchat Staging (`models/staging/snapchat/`):**
  * `stg_snapchat__ads` — Standardizes Snapchat ad IDs (`ad_id`), ad group foreign keys (`adgroup_id`), ad names, and update timestamps.
  * `stg_snapchat__adgroups` — Standardizes surrogate keys (`surrogate_key`), ad group IDs (`adgroup_id`), campaign foreign keys (`campaign_id`), ad group names, and update timestamps.
  * `stg_snapchat__campaigns` — Standardizes campaign IDs (`campaign_id`), account IDs (`account_id`), and campaign names.
  * `stg_snapchat__ads_stats` — Standardizes ad detail identifiers (`ad_detail_id`), spend/impression/click metrics, currency, country code, `ad_date`, and `data_src`.

### Intermediate (`models/intermediate/` — Materialized as `table`)
* **Facebook Intermediate (`models/intermediate/facebook/`):**
  * `int_facebook__ads_stat` — Deduplicates incoming staging records, generates the surrogate primary key (`ads_stat_sk`), replaces null metrics with `0.00` / `0` via `COALESCE` across `spend`, `impressions`, and `clicks` at the `(ad_id, account_id, ad_date)` grain, and tags records with `data_source = 'facebook_ads'`.
  * `int_facebook__ads_enriched` — Deduplicates dimension inputs and joins `stg_facebook__ads` with `stg_facebook__adgroups`, `stg_facebook__campaigns`, and `stg_facebook__accounts` via `LEFT JOIN` to expose full ad hierarchy metadata and account-level currency (`USD` / `EUR`).
* **Snapchat Intermediate (`models/intermediate/snapchat/`):**
  * `int_snapchat__ads_stats` — Deduplicates incoming staging stats, generates the surrogate primary key (`ads_stat_sk`), coalesces null metrics to `0.00` / `0`, and standardizes ISO country codes (`de` → `Germany`, `at` → `Austria`, `ch` → `Switzerland`, `us` → `United States`) while preserving geographic granularity (`ad_id`, `ad_date`, `country`).
  * `int_snapchat__ads_enriched` — Deduplicates incoming staging history records (such as selecting the latest record per `adgroup_id` via `ROW_NUMBER() OVER (PARTITION BY adgroup_id ORDER BY adgroup_updated_at DESC)` with `QUALIFY RN = 1`) and joins ads, ad groups, and campaigns via `LEFT JOIN`.

### Marts (`models/marts/` — Materialized as `incremental` & `table`)
* `marts__ads_performance` *(Incremental — `insert_overwrite`, partitioned by `ad_date`)* — Unions enriched Facebook and Snapchat ad performance records (`ads_stat_sk`, `ad_id`, `account_id`, `campaign_name`, `spend`, `impressions`, `clicks`, `currency`, `country` defaulted to `'N/A'` for Facebook, `ad_date`, `data_source`) at a unified grain of one row per `(ad_id, ad_date, country)`. Implements a **3-day rolling lookback** (`WHERE ad_date >= DATEADD(day, -3, (SELECT MAX(ad_date) FROM {{ this }}))`) to capture late-arriving ad platform metrics idempotently.
* `facts__agg_campaign` *(Table)* — Aggregates campaign-level performance grouped by `campaign_name` and `currency`, computing `total_spend`, `total_impressions`, `total_clicks`, `ctr` (`SUM(clicks) / NULLIF(SUM(impressions), 0)`), `cpc` (`SUM(spend) / NULLIF(SUM(clicks), 0)`), and `cpm` (`(SUM(spend) / NULLIF(SUM(impressions), 0)) * 1000`).
* `facts__agg_platform` *(Table)* — Aggregates platform-level performance grouped by `data_source` and `currency` with the same `total_spend`, `total_impressions`, `total_clicks`, `ctr`, `cpc`, and `cpm` KPIs.

---
## Data Lineage
<img width="1352" height="785" alt="image" src="https://github.com/user-attachments/assets/b81df4b0-acd4-4b91-a932-3fac5e71c4f0" />

---


## 7. Models, Macros & Packages

### Models
The dbt project organizes transformations into **17 models** across three layers (`staging`, `intermediate`, and `marts`), combining platform-specific standardization with unified cross-platform reporting:

* **Staging (9 models — `view`):**
  * **Facebook:** `stg_facebook__accounts`, `stg_facebook__adgroups`, `stg_facebook__ads`, `stg_facebook__campaigns`, `stg_facebook__ads_stats`
  * **Snapchat:** `stg_snapchat__ads`, `stg_snapchat__adgroups`, `stg_snapchat__campaigns`, `stg_snapchat__ads_stats`
* **Intermediate (4 models — `table`):**
  * **Facebook:** `int_facebook__ads_stat` (cleaned daily ad metrics + `ads_stat_sk`), `int_facebook__ads_enriched` (account, campaign, ad group, and ad hierarchy)
  * **Snapchat:** `int_snapchat__ads_stats` (cleaned country-level ad metrics + `ads_stat_sk` + standardized country names), `int_snapchat__ads_enriched` (deduplicated ad group history joined with ads and campaigns)
* **Marts (3 models — `incremental` / `table`):**
  * `marts__ads_performance` (`incremental`, `insert_overwrite` partitioned by `ad_date` with a 3-day lookback)
  * `facts__agg_campaign` (`table`, campaign & currency rollups with `ctr`, `cpc`, and `cpm`)
  * `facts__agg_platform` (`table`, platform & currency rollups with `ctr`, `cpc`, and `cpm`)

### Macros
* **`macros/generate_schema_name.sql`:** Overrides dbt's default schema-concatenation behaviour (`<target_schema>_<custom_schema>`) so models with a custom schema (`staging`, `intermediate`, `mart`, `elementary`) write directly to that clean schema name (`custom_schema_name | trim`), while models without a custom schema fall back to `target.schema`. This keeps schema names deterministic across environments while isolating runs by target catalog/warehouse configuration.

### Packages
External dbt dependencies are managed in `packages.yml` (and pinned via `package-lock.yml`) and installed with `dbt deps`:

* **`elementary-data/elementary` (`0.26.1`):** Captures run telemetry, test outcomes, and data observability artefacts for reporting and monitoring.
* **`dbt-labs/dbt_utils` (`1.4.1`):** Provides reusable SQL/test utilities, including composite-key uniqueness checks (`dbt_utils.unique_combination_of_columns`).

---

## 8. Data Quality & Tests

Data quality is enforced declaratively in YAML schema files across staging, intermediate, and mart models, paired with source freshness checks and Elementary observability artefacts:

* **Source Freshness & Event Time:** Both `facebook_ads` and `snapchat_ads` sources define `freshness` (`warn_after: 2 days`) alongside `event_time` fields (`ad_date` and `*_updated_at` timestamps) to flag stale ingestion early.
* **Primary Key & Referential Integrity Tests:**
  * Staging models enforce `not_null` and `unique` on entity primary keys (`ad_id`, `account_id`, `adgroup_id`, `campaign_id`, `surrogate_key`) and `relationships` tests across foreign keys (`campaign_id`, `adgroup_id`, `account_id`, and `ad_detail_id` → `stg_snapchat__ads.ad_id`).
  * Intermediate models enforce `not_null` on keys/dates/data sources, `unique` on dimension primary keys (`ad_id`), and `relationships` linking fact models to enriched dimension models.
* **Composite Grain Uniqueness:**
  * `int_facebook__ads_stat` tests `dbt_utils.unique_combination_of_columns` across `["ad_id", "account_id", "ad_date"]`.
  * `int_snapchat__ads_stats` tests `dbt_utils.unique_combination_of_columns` across `["ad_id", "ad_date", "country"]`.
* **Domain & Metric Contracts:**
  * `ad_status` on Facebook ads is validated via `accepted_values` (`['ACTIVE', 'PAUSED', 'ARCHIVED', 'DELETED']`).
  * Core fact and mart columns (`ad_id`, `spend`, `impressions`, `clicks`, `currency`, `ad_date`, `campaign_name`, `data_source`) enforce `not_null` constraints before downstream BI and analytical consumption.

 ---
### Test screenshot from Elementary
  <img width="1244" height="873" alt="image" src="https://github.com/user-attachments/assets/abb7b9e1-fed7-40c8-ba3a-d350ee4bf73f" />

 ---
 
 
## 9. Orchestration — Airflow

The pipeline is orchestrated via Apache Airflow (`airflow/dags/project_dag.py`) running on a custom Airflow `3.4.0` image (`Dockerfile.airflow`) with `apache-airflow-providers-airbyte` and `apache-airflow-providers-docker` installed.

### DAG Configuration & Task Graph
* **DAG ID:** `marketing_analytics_dbt_dag`
* **Schedule & Catchup:** Scheduled daily (`schedule="@daily"`) starting `2025-01-01` (UTC) with `catchup=False` so historical intervals do not backfill automatically on deployment.
* **Execution Chain:**
  `trigger_airbyte_sync` → `wait_for_airbyte_sync` → `staging_marketing` → `intermediate_marketing` → `mart_marketing`

### Operator & Runtime Details
* **Airbyte Ingestion (`AirbyteTriggerSyncOperator` + `AirbyteJobSensor`):** Triggers an asynchronous Airbyte sync (`asynchronous=True`) against connection `99a9e627-12c2-4dc2-bfde-e6e19d48e14a` via `airbyte_default`, then polls until completion using `AirbyteJobSensor` (`poke_interval=60` seconds, `timeout=3600` seconds).
* ** Containerised dbt Execution (`DockerOperator`):** Runs `uv run dbt build --select <layer>` for `staging`, `intermediate`, and `mart` inside the `marketing_analytics` container over `/var/run/docker.sock` (`api_version="auto"`, `network_mode="bridge"`, `mount_tmp_dir=False`, `auto_remove="success"`).
* **Dynamic Environment Injection:** Filters `os.environ` for keys starting with `DATABRRICKS_` and passes them into each `DockerOperator` task at runtime rather than hardcoding credentials in DAG code.

---

## 10. Idempotency, Backfill & Retries

* **Idempotency Across Layers:**
  * **Ingestion (Airbyte):** Uses **Incremental | Append + Deduped** sync mode keyed by primary key (or 3-column composite grain for fact tables without a single PK: `(ad_id, account_id, ad_date)` for Facebook stats and `(ad_detail_id, ad_date, country)` for Snapchat stats), preventing duplicate raw rows on re-runs.
  * **Intermediate (`materialized = table`):** Rebuilds intermediate tables deterministically with `ROW_NUMBER()` deduplication, surrogate keys (`ads_stat_sk`), and `COALESCE` metric normalization.
  * **Marts (`marts__ads_performance`):** Uses `incremental` materialization with `incremental_strategy = 'insert_overwrite'` partitioned by `ad_date` and a **3-day rolling lookback** (`ad_date >= DATEADD(day, -3, (SELECT MAX(ad_date) FROM {{ this }}))`), overwriting affected date partitions cleanly on re-runs without duplicating spend, impressions, or clicks, while also capturing late-arriving ad metrics within the 3-day window.
* **Backfills:** Because `catchup=False` is set on the DAG, historical backfills are executed intentionally—either by triggering Airbyte / dbt runs for targeted date windows or running `dbt build --full-refresh` when schema or model logic changes require full recomputation.
* **Retries & Time Intervals:** Planned/configured reliability controls include **3 retries** on transient task failures paired with explicit retry intervals/backoff and sensor polling intervals (`poke_interval=60`s, `timeout=3600`s) so temporary network, API, or warehouse hiccups recover without manual intervention.

---


## 11. Environment — Dev vs Prod

The platform uses isolated Databricks catalogs, schemas, and dbt targets across environments while treating `marketing_prod.raw` as the single source of truth for ingested raw data:

* **Single Source of Truth (`marketing_prod.raw`):** Airbyte lands ingested Facebook and Snapchat tables into `marketing_prod.raw`. Both development and transformed downstream workflows read from this centralized raw layer rather than duplicating raw ingestion pipelines.
* **Development (`dev`):** Uses the `marketing_dev` catalog (`staging`, `intermediate`, `mart` schemas) and `DEV_HTTP_PATH` / `DEV_*` variables so local and feature work can be built and tested safely without polluting production reporting tables.
* **CI (`ci`):** Triggered on pull requests against `CI_CATALOG` and `CI_SCHEMA` using `DATABRICKS_HOST`, `DEV_HTTP_PATH`, and `DATABRICKS_PAT_TOKEN` to validate changes in an isolated test context before merging.
* **Production (`prod` / `production`):** Targets `PROD_CATALOG`, `PROD_SCHEMA`, and `PROD_HTTP_PATH` using service principal credentials (`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET`) for production deployments and scheduled runs.

---

## 12. CI/CD — GitHub Actions + Docker

GitHub Actions automates validation on pull requests and deployment on pushes to `main` inside `marketing_analytics_dbt`, while Docker images package isolated, reproducible runtimes for both Airflow and dbt.

### Continuous Integration (`dbt_ci.yml`)
* **Trigger:** Pull requests (`opened`, `synchronize`, `reopened`) with `contents: read`, `pull-requests: write`, and `actions: write` permissions.
* **Runtime & Environment:** Runs on `ubuntu-latest` with working directory `marketing_analytics_dbt`, injecting `DATABRICKS_HOST`, `DEV_HTTP_PATH`, `CI_CATALOG`, `CI_SCHEMA`, and `DATABRICKS_PAT_TOKEN`.
* **Pipeline Steps:**
  1. Checks out the repository (`actions/checkout@v4`) and sets up Python `3.11` + `uv` (`astral-sh/setup-uv@v5` with caching enabled).
  2. Installs dependencies (`uv sync`, `uv run dbt deps`) and verifies connectivity (`uv run dbt debug`).
  3. Builds and tests models against `--target ci` with `--exclude tag:skip_ci --fail-fast`, then generates dbt docs (`uv run dbt docs generate --target ci`).

### Production Deployment (`dbt_prod.yml`)
* **Trigger:** Pushes to `main` with `contents: read` and `actions: write` permissions.
* **Runtime & Environment:** Runs on `ubuntu-latest` with working directory `marketing_analytics_dbt`, injecting `DATABRICKS_HOST`, `PROD_HTTP_PATH`, `PROD_CATALOG`, `PROD_SCHEMA`, `DATABRICKS_CLIENT_ID` (from `PROD_CLIENT_ID`), and `DATABRICKS_CLIENT_SECRET` (from `PROD_CLIENT_SECRET`).
* **Pipeline Steps:**
  1. Checks out the repository (`actions/checkout@v4`) and configures Python `3.11` + `uv` (`astral-sh/setup-uv@v5` with caching enabled).
  2. Installs dependencies (`uv sync`, `uv run dbt deps`) and checks connection (`uv run dbt debug --target prod`).
  3. Builds and tests production models with `uv run dbt build --target production --exclude tag:skip_prod --fail-fast` and generates docs (`uv run dbt docs generate --target production`).

### Containerization (`Dockerfile.dbt` & `Dockerfile.airflow`)
* **dbt Runtime (`marketing_analytics_dbt/Dockerfile.dbt`):**
  * Built on `python:3.11-slim` with `git` installed and the `uv` package manager copied directly from `ghcr.io/astral-sh/uv:latest`.
  * Runs under a dedicated non-root user (`babatunde`) inside `/app` for container security best practices.
  * Installs locked Python dependencies (`uv sync --frozen --no-dev` from `pyproject.toml` and `uv.lock`) and pre-installs dbt packages (`uv run dbt deps`) at image build time so Airflow `DockerOperator` tasks start quickly without downloading packages at runtime.
* **Airflow Runtime (`Dockerfile.airflow` & `docker-compose.yaml`):** Extends `apache/airflow:3.4.0` with `apache-airflow-providers-airbyte` and `apache-airflow-providers-docker` pre-installed to orchestrate Airbyte syncs and containerized dbt runs.

---

## 13. How to Reproduce (Setup)

### Prerequisites
* **Python 3.11+** and **`uv`** package manager (for local execution)
* **Docker & Docker Compose** (for containerized Airflow & dbt execution)
* **Databricks Workspace** with SQL Warehouse access and `marketing_prod.raw` populated via Airbyte
* **Airbyte Instance** configured with Google Drive source and Databricks destination (`airbyte_default` connection in Airflow)

---

### Option A: Local Development Setup (`uv` + `dbt`)

1. **Clone the repository:**
   ```bash
   git clone https://github.com/spaceform02/marketing_advertisement.git
   cd marketing_advertisement

 2. **Install uv (if not already installed)**:
    * macOS / Linux
      ```bash
      curl -LsSf [https://astral.sh/uv/install.sh](https://astral.sh/uv/install.sh) | sh

    * Windows (PowerShell)
       ```bash
       powershell -ExecutionPolicy ByPass -c "irm [https://astral.sh/uv/install.ps1](https://astral.sh/uv/install.ps1) | iex"

3. **Install Python dependencies (dbt-databricks, Elementary CLI, etc.) from uv.lock**
     ```bash
     cd marketing_analytics_dbt
     uv sync --frozen

5. **Install dbt packages (elementary-data/elementary & dbt-labs/dbt_utils):**
      ```bash
       uv run dbt deps

6. **Configure environment variables in a local .env file**
      ```bash
       DATABRICKS_HOST=<your-databricks-workspace-host>
       DATABRICKS_PAT_TOKEN=<your-databricks-pat-token>
       DEV_HTTP_PATH=<your-dev-sql-warehouse-http-path>
       DEV_CATALOG=marketing_dev
       DEV_SCHEMA=staging
       DBT_TARGET=dev

7. **Verify connection and run dbt models & tests:**
      ```bash
      uv run dbt debug
      uv run dbt build


### Option B: Containerized Setup (Docker + Airflow)

1.  **Build the dbt Docker image (marketing_analytics)**
    ```bash
    docker build -t marketing_analytics -f marketing_analytics_dbt/Dockerfile.dbt marketing_analytics_dbt

2.  **Build and start the Airflow orchestration stack:**
     ```bash
     docker build -t airflow_marketing -f Dockerfile.airflow .
     docker compose -f docker-compose.yaml up -d --build

3.  **Trigger the pipeline:**
   * Open the Airflow UI at http://localhost:8080, verify the airbyte_default connection under Admin → Connections, and trigger marketing_analytics_dbt_dag.

---

## 14. Security & Secrets

* **Zero Secrets in Version Control:** `.gitignore` excludes `.env`, `.env.*`, credentials, and local artifacts so no Personal Access Tokens, client secrets, or host URLs are committed to GitHub.
* **Environment-Isolated Authentication:**
  * **Local & CI (`dev` / `ci`):** Authenticates via scoped `DATABRICKS_PAT_TOKEN` injected from local `.env` or GitHub Actions Encrypted Secrets.
  * **Production (`dbt_prod.yml`):** Authenticates via Databricks Service Principal OAuth credentials (`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET`) stored as GitHub Actions secrets (`PROD_CLIENT_ID` / `PROD_CLIENT_SECRET`), eliminating reliance on personal user tokens in production.
* **Runtime Secret Injection in Airflow:** `airflow/dags/project_dag.py` dynamically filters `os.environ` (`DATABRICKS_*`) and passes credentials into `DockerOperator` containers at runtime rather than hardcoding secrets in DAG files or Docker images.
* **Least-Privilege Container Execution:** `Dockerfile.dbt` switches to a dedicated non-root user (`babatunde`) instead of running dbt workloads as `root`.

---

## 15. Repository Structure

```text
.
├── .github/
│   └── workflows/
│       ├── dbt_ci.yml               # Pull request CI validation (--target ci)
│       └── dbt_prod.yml             # Production deployment on push to main (--target production)
├── airflow/
│   ├── config/
│   │   └── airflow.cfg              # Airflow runtime configuration
│   └── dags/
│       └── project_dag.py           # Weekly DAG (AirbyteTriggerSyncOperator + DockerOperator)
├── marketing_analytics_dbt/
│   ├── analyses/                    # Ad-hoc analytical queries
│   ├── edr_target/                  # Elementary observability outputs & HTML report
│   ├── macros/
│   │   └── generate_schema_name.sql # Custom schema routing across dev/ci/prod
│   ├── models/
│   │   ├── staging/
│   │   │   ├── facebook/            # Facebook source & staging views + YAML tests
│   │   │   └── snapchat/            # Snapchat source & staging views + YAML tests
│   │   ├── intermediate/
│   │   │   ├── facebook/           # Facebook deduplicated stats & enriched dimensions
│   │   │   └── snapchat/            # Snapchat deduplicated stats, country mapping & enriched dims
│   │   └── marts/                   # Incremental ads performance fact & campaign/platform marts
│   ├── seeds/                       # Static reference data
│   ├── snapshots/                   # SCD Type-2 snapshot definitions
│   ├── tests/                       # Custom singular data tests
│   ├── Dockerfile.dbt               # Python 3.11 + uv non-root dbt container image
│   ├── dbt_project.yml              # Layer schemas, materializations & project config
│   ├── packages.yml                 # elementary-data/elementary & dbt-labs/dbt_utils
│   ├── package-lock.yml             # Pinned dbt package versions
│   ├── pyproject.toml               # Python project & dbt-databricks dependencies
│   └── uv.lock                      # Locked Python dependency tree
├── .gitignore                       # Excludes .env files, secrets, target/logs & caches
├── Dockerfile.airflow               # Airflow 3.4.0 image with Airbyte & Docker providers
└── docker-compose.yaml              # Local Airflow multi-container orchestration stack
```

---
## 16. Key Learning
- End-to-End ELT & Separation of Concerns
- Multi-Layer Idempotency & Late-Data Handling
- Cross-Platform Data Modelling (Medallion Architecture)
- Automated Data Quality & Observability
- Containerized & Reproducible Execution
- Environment Isolation & CI/CD Governance
- Defensive Engineering
- Apache Airflow Orchestration
- Docker Containerization

---
## 17. Author
**Babatunde Olawale John**
* 📧 **Email:** johnbabatunde1994@gmail.com
