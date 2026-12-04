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
- [14. Power BI](#14-power-bi)
- [15. Security & Secrets](#15-security--secrets)
- [16. Repo Structure](#16-repo-structure)
- [17. Future Improvements](#17-future-improvements)

---

## 1. Business Problem
The Marketing department runs paid advertising campaigns across **Facebook Ads** and **Snapchat Ads** and regularly needs to evaluate spend, impressions, clicks, performance trends over time, and cross-platform differences. Currently, marketers log into each ad platform individually and export campaign data into Excel spreadsheets for manual consolidation, creating five core bottlenecks:

* **Time-consuming analysis:** Marketers spend significant manual effort pulling exports from separate platforms and combining spreadsheets.
* **No unified view:** Facebook and Snapchat structure and name their advertising data differently, making apples-to-apples cross-platform comparison difficult.
* **Limited accessibility:** Campaign data remains siloed within the Marketing team rather than accessible across the organization.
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

## 5. Data Sources & Description
Raw paid advertising datasets for **Facebook Ads** and **Snapchat Ads** are synced from Google Drive into Databricks (`marketing_prod.raw`) with source freshness configured (`warn_after: 2 days`) and event timestamps tracked across fact and dimension tables.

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
