# Data Engineering Job Market — ETL Pipeline, Star Schema Warehouse & Analytics

An end-to-end **SQL Data Engineering portfolio project** built with **DuckDB** (with optional **MotherDuck** cloud support). It ingests raw and flat job posting CSV datasets from Google Cloud Storage, models them into a normalized **star schema data warehouse**, builds four specialized **analytical data marts** (including incremental `MERGE` upserts), and delivers **job market insights** on skill demand and compensation.

---

![Data Engineering Job Market Summary](https://github.com/XxArifDanialxX/Data_Engineering_Portfolio/blob/main/images/Summary.jpg)

## Executive Summary

- **End-to-End ETL Pipeline:** Automated extraction of CSV data from Google Cloud Storage into a DuckDB star schema warehouse (`company_dim`, `skills_dim`, `job_postings_fact`, `skills_job_dim`) with idempotent DDL/DML and referential integrity checks.
- **Dimensional Modeling & Data Marts:** Designed four downstream mart schemas (`flat_mart`, `skills_mart`, `priority_mart`, `company_mart`) featuring additive fact tables, nested `STRUCT` arrays, bridge tables, and surrogate keys.
- **Production Upsert Pattern:** Implemented incremental table synchronization in [`06_update_priority_mart.sql`](./Projects/2_WH_Mart_Build/06_update_priority_mart.sql) using SQL `MERGE INTO` (`INSERT`, `UPDATE`, and `DELETE` in a single atomic operation).
- **Semi-Structured Data Normalization:** Built a standalone pipeline converting a flat CSV containing stringified Python skill lists (`['sql', 'python', 'aws']`) into a normalized relational star schema via `STRING_SPLIT`, `UNNEST`, and `ROW_NUMBER()`.
- **Actionable Analytics:** Authored multi-table analytical queries identifying top in-demand, highest-paying, and highest-ROI skills for remote Data Engineers.

### 1-Minute Code Tour

If you are reviewing this project quickly, these files best showcase the engineering patterns used:

1. [`build_dw_marts.sql`](./Projects/2_WH_Mart_Build/build_dw_marts.sql) — Master pipeline orchestrating the warehouse and all four data marts
2. [`02_load_schema_dw.sql`](./Projects/2_WH_Mart_Build/02_load_schema_dw.sql) — Direct GCS extraction, ordered FK loading, and orphaned-key data quality checks
3. [`04_create_skills_mart.sql`](./Projects/2_WH_Mart_Build/04_create_skills_mart.sql) — Dimensional mart (`fact_skill_demand_monthly`) with clean additive measures
4. [`06_update_priority_mart.sql`](./Projects/2_WH_Mart_Build/06_update_priority_mart.sql) — Incremental snapshot updates using `MERGE INTO`
5. [`03_populate_skills_dim.sql`](./Projects/3_Flat_to_WH_Build/03_populate_skills_dim.sql) — Parsing embedded list strings into a deduplicated dimension table
6. [`03_optimal_skills.sql`](./Projects/1_EDA/03_optimal_skills.sql) — Combined demand & median salary ranking query

---

## Problem & Solution

**Problem:** Raw job posting feeds arrive as flat CSV files—often with skills embedded as unstructured list strings—making cross-entity joins, time-series aggregation, and consistent BI reporting slow and error-prone.

**Solution:**
1. **Normalize** source data into a single-source-of-truth **star schema** warehouse with explicit primary/foreign keys and a many-to-many job–skill bridge table.
2. **Pre-aggregate & tailor** downstream **data marts** for distinct consumption patterns (ad-hoc exploration, monthly skill trends, priority role tracking, and company hiring analytics).
3. **Analyze** the modeled warehouse to answer concrete career and hiring questions for the remote Data Engineer market.

---

## Architecture & Data Model

```mermaid
flowchart LR
    GCS["Google Cloud Storage<br/>(Public CSV Feeds)"] --> DW["DuckDB Data Warehouse<br/>(Star Schema: main)"]
    DW --> Flat["flat_mart<br/>(Denormalized + STRUCT[])"]
    DW --> Skills["skills_mart<br/>(Monthly Additive Fact)"]
    DW --> Priority["priority_mart<br/>(Snapshot + MERGE Upsert)"]
    DW --> Company["company_mart<br/>(Hiring Trends + Bridges)"]
    DW --> EDA["Job Market EDA<br/>(Demand, Salary & Optimal ROI)"]
```

### Warehouse Star Schema (`main`)

```mermaid
erDiagram
    company_dim ||--o{ job_postings_fact : "company_id"
    job_postings_fact ||--o{ skills_job_dim : "job_id"
    skills_dim ||--o{ skills_job_dim : "skill_id"

    company_dim {
        INTEGER company_id PK
        VARCHAR name
        VARCHAR link
        VARCHAR link_google
        VARCHAR thumbnail
    }

    job_postings_fact {
        INTEGER job_id PK
        INTEGER company_id FK
        VARCHAR job_title_short
        VARCHAR job_title
        VARCHAR job_location
        BOOLEAN job_work_from_home
        TIMESTAMP job_posted_date
        DOUBLE salary_year_avg
        DOUBLE salary_hour_avg
    }

    skills_job_dim {
        INTEGER skill_id PK,FK
        INTEGER job_id PK,FK
    }

    skills_dim {
        INTEGER skill_id PK
        VARCHAR skills
        VARCHAR type
    }
```

---

## Tech Stack

| Category | Tools & Technologies |
| :--- | :--- |
| **Query Engine & Storage** | DuckDB (local OLAP), MotherDuck (optional cloud DW), Google Cloud Storage (source CSVs) |
| **SQL & Modeling** | ANSI/DuckDB SQL — DDL, DML, `MERGE INTO`, CTEs, Window Functions, `UNNEST`, `STRUCT` arrays, Star Schema |
| **Automation & Workflow** | DuckDB Master Scripts (`.read`), Bash (`set -e`), Git & GitHub |

---

## Project Modules

### 1. Data Warehouse & Analytical Marts Pipeline ([`Projects/2_WH_Mart_Build/`](./Projects/2_WH_Mart_Build/))

End-to-end idempotent pipeline orchestrated by [`build_dw_marts.sql`](./Projects/2_WH_Mart_Build/build_dw_marts.sql):

| Layer / Schema | Key Tables | Engineering Highlights |
| :--- | :--- | :--- |
| **`main` (Warehouse)** | `company_dim`, `skills_dim`, `job_postings_fact`, `skills_job_dim` | Ordered dimension-first loading from GCS via `read_csv`, enforced PK/FK constraints, and automated orphaned-key integrity checks. |
| **`flat_mart`** | `flat_mart.job_postings` | Denormalized ad-hoc table aggregating many-to-many skills into a nested `STRUCT(type VARCHAR, name VARCHAR)[]` column. |
| **`skills_mart`** | `dim_skill`, `dim_date_month`, `fact_skill_demand_monthly` | Monthly grain (`skill_id + month_start_date + job_title_short`) with strictly additive measures (`postings_count`, `remote_postings_count`, `health_insurance_postings_count`, `no_degree_mention_count`). |
| **`priority_mart`** | `priority_roles`, `priority_jobs_snapshot` | Snapshot tracking for target roles updated incrementally via `MERGE INTO` (`WHEN MATCHED`, `WHEN NOT MATCHED`, `WHEN NOT MATCHED BY SOURCE THEN DELETE`). |
| **`company_mart`** | `dim_company`, `dim_job_title_short`, `dim_location`, `dim_date_month` + bridge & fact tables | Tracks hiring volume by company, role, location, and month using surrogate keys and bridge tables. |

---

### 2. Flat CSV to Star Schema Normalization ([`Projects/3_Flat_to_WH_Build/`](./Projects/3_Flat_to_WH_Build/))

Standalone ETL pipeline transforming a single denormalized CSV (`job_postings_flat.csv`) into the star schema:

- **List Parsing:** Cleans and explodes Python-style skill arrays (`['sql', 'python', 'aws']`) into relational rows using `REPLACE`, `STRING_SPLIT`, and `UNNEST`.
- **Deduplication & Surrogate Keys:** Generates sequential keys with `ROW_NUMBER() OVER (...)` for `company_dim` and `skills_dim`.
- **Verification & Automation:** Validates row counts and end-to-end multi-table joins in [`06_verify_schema.sql`](./Projects/3_Flat_to_WH_Build/06_verify_schema.sql), executable via [`build_warehouse.sql`](./Projects/3_Flat_to_WH_Build/build_warehouse.sql) or [`build_warehouse.sh`](./Projects/3_Flat_to_WH_Build/build_warehouse.sh).

---

### 3. Job Market Exploratory Data Analysis ([`Projects/1_EDA/`](./Projects/1_EDA/))

Analytical SQL queries over remote **Data Engineer** postings answering three core market questions:

| Analysis | Script | Key Insights |
| :--- | :--- | :--- |
| **Top Demanded Skills** | [`01_top_demanded_skills.sql`](./Projects/1_EDA/01_top_demanded_skills.sql) | **SQL** (29,221) and **Python** (28,776) dominate core demand, followed by **AWS** (17,823), **Azure** (14,143), **Spark** (12,799), and **Airflow** (9,996). |
| **Top Paying Skills** | [`02_top_paying_skills.sql`](./Projects/1_EDA/02_top_paying_skills.sql) | Among skills with ≥ 100 postings, **Rust** ($210K median), **Terraform** ($184K), **Golang** ($184K), **Spring** ($175.5K), and **Neo4j** ($170K) command the highest salaries. |
| **Optimal Skills (Demand × Pay)** | [`03_optimal_skills.sql`](./Projects/1_EDA/03_optimal_skills.sql) | Ranking by `LN(demand) × median_salary / 1,000,000` highlights **Terraform** (0.98), **Python** (0.95), **AWS** (0.92), **SQL** (0.91), **Airflow** (0.90), and **Spark** (0.87) as the highest-value skill investments. |

---

## How to Run Locally

### Prerequisites

- Install the [DuckDB CLI](https://duckdb.org/docs/installation/)
- Internet access (datasets are streamed directly from public Google Cloud Storage URLs)

### 1. Build the Data Warehouse & Data Marts

```bash
cd Projects/2_WH_Mart_Build

# Local DuckDB database file
duckdb dw_marts.duckdb -c ".read build_dw_marts.sql"

# Optional: MotherDuck cloud database (requires MOTHERDUCK_TOKEN env var)
duckdb "md:dw_marts" -c ".read build_dw_marts.sql"
```

### 2. Run the Job Market EDA Queries

```bash
cd Projects/1_EDA
duckdb ../2_WH_Mart_Build/dw_marts.duckdb -c ".read 01_top_demanded_skills.sql"
duckdb ../2_WH_Mart_Build/dw_marts.duckdb -c ".read 02_top_paying_skills.sql"
duckdb ../2_WH_Mart_Build/dw_marts.duckdb -c ".read 03_optimal_skills.sql"
```

### 3. Run the Flat-to-Warehouse Normalization Pipeline

```bash
cd Projects/3_Flat_to_WH_Build
duckdb flat_dw.duckdb -c ".read build_warehouse.sql"
```

---

## Repository Structure

```text
.
├── Projects/
│   ├── 1_EDA/                          # Remote Data Engineer job market analysis
│   │   ├── 01_top_demanded_skills.sql
│   │   ├── 02_top_paying_skills.sql
│   │   ├── 03_optimal_skills.sql
│   │   └── README.md
│   ├── 2_WH_Mart_Build/                # Star schema warehouse + 4 analytical marts
│   │   ├── 01_create_tables_dw.sql
│   │   ├── 02_load_schema_dw.sql
│   │   ├── 03_create_flat_mart.sql
│   │   ├── 04_create_skills_mart.sql
│   │   ├── 05_create_priority_mart.sql
│   │   ├── 06_update_priority_mart.sql
│   │   ├── 07_create_company_mart.sql
│   │   ├── build_dw_marts.sql
│   │   └── README.md
│   ├── 3_Flat_to_WH_Build/             # Flat CSV parsing & normalization pipeline
│   │   ├── 00_load_data.sql
│   │   ├── 01_create_tables.sql
│   │   ├── 02_populate_company_dim.sql
│   │   ├── 03_populate_skills_dim.sql
│   │   ├── 04_populate_fact_table.sql
│   │   ├── 05_populate_bridge_table.sql
│   │   ├── 06_verify_schema.sql
│   │   ├── build_warehouse.sql
│   │   ├── build_warehouse.sh
│   │   └── README.md
│   └── README.md
├── .gitignore
└── README.md
```

---

## Skills Demonstrated

- **Dimensional Modeling:** Star schema design, explicit grain definition, bridge tables for many-to-many relationships, surrogate key generation, and additive fact measures.
- **ETL Engineering:** Cloud CSV ingestion, dependency-ordered loads, idempotent script design (`DROP ... IF EXISTS`), and post-load referential integrity validation.
- **Incremental Data Processing:** Atomic `MERGE INTO` upserts handling inserts, updates, and source deletions.
- **Advanced SQL & Semi-Structured Data:** CTEs, window functions, `STRING_SPLIT` / `UNNEST` list normalization, nested `STRUCT` array aggregation, and log-normalized statistical ranking.

---

## Acknowledgments

Dataset and project curriculum inspired by [Luke Barousse's *SQL for Data Engineering*](https://github.com/lukebarousse/SQL_Data_Engineering_Course) course.
