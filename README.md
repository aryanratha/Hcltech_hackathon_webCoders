# ABC Motors — Automobile Manufacturing Cloud Data Engineering & AI Platform

![Snowflake](https://img.shields.io/badge/Warehouse-Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)
![AWS S3](https://img.shields.io/badge/Data_Lake-AWS_S3-FF9900?style=for-the-badge&logo=amazons3&logoColor=white)
![dbt](https://img.shields.io/badge/Transform-dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Orchestration-Airflow_3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![OpenAI](https://img.shields.io/badge/AI-OpenAI_GPT--4o--mini-412991?style=for-the-badge&logo=openai&logoColor=white)
![Streamlit](https://img.shields.io/badge/BI-Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)

An end-to-end **Medallion Architecture** (`Bronze → Silver → Gold`) batch and CDC data engineering platform built with **Snowflake, AWS S3, dbt, Apache Airflow 3, OpenAI (LLM Enrichment, RAG Chat, Text-to-SQL), and Streamlit**. Modeled on the architecture and engineering patterns of [`darshilparmar/zomato-ai-data-engineering-end-to-end-project`](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project).

> **Case Study Goal:** Build a centralized cloud data warehouse for **ABC Motors** with **exactly 5 conformed dimensions and 2 fact tables**, supporting Day 1 baseline loads, Day 2 & Day 3 incremental CDC (`INSERT` / `UPDATE` / `DELETE`), quarantine handling, late-arriving dimension keys, automated reconciliation, manufacturing & sales KPIs, and AI-powered analytics.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Dimensional Data Model](#dimensional-data-model)
- [Tech Stack](#tech-stack)
- [Repository Structure](#repository-structure)
- [Data Quality & CDC Reconciliation](#data-quality--cdc-reconciliation)
- [Verified Core KPIs](#verified-core-kpis)
- [Quick Start — Option A: Local Zero-Cloud Mode](#quick-start--option-a-local-zero-cloud-mode)
- [Quick Start — Option B: Full Cloud Stack](#quick-start--option-b-full-cloud-stack)
- [Operational Design & Best Practices](#operational-design--best-practices)

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Source Systems"]
        CSV["CSV Master & Sales<br/>(Vehicles, Plants, Dealers, Calendar)"]
        CDC["Production & Sales CDC<br/>(Day 1 + Day 2 + Day 3)"]
        JSON["Quality Inspections<br/>(Synthetic JSON Events)"]
    end

    subgraph Lake["AWS S3 Data Lake"]
        S3["s3://bucket/raw/<br/>day1/ | day2/ | day3/"]
    end

    subgraph Snowflake["Snowflake Cloud Warehouse (ABC_MOTORS_DB)"]
        RAW["Bronze: RAW<br/>(COPY INTO + VARIANT)"]
        STG["Silver: STAGING<br/>(dbt Views + Dedup + FX)"]
        QNT["QUARANTINE<br/>(Invalid VIN / Formula / Op)"]
        GOLD["Gold: MARTS<br/>(5 Conformed Dims + 2 Facts)"]
        KPI["ANALYTICS & AUDIT<br/>(KPIs + Recon Logs)"]
        AI_DB["AI Schema<br/>(Enriched Notes + Embeddings)"]
    end

    subgraph Serving["Orchestration, AI & BI"]
        AF["Apache Airflow 3<br/>(Daily Docker DAG)"]
        LLM["OpenAI gpt-4o-mini +<br/>text-embedding-3-small"]
        UI["Streamlit Dashboard<br/>(KPIs + Recon + RAG + Text-to-SQL)"]
    end

    CSV --> S3
    CDC --> S3
    JSON --> S3
    S3 -->|"Keyless IAM Storage Integration"| RAW
    RAW --> STG
    RAW --> QNT
    STG -->|"Incremental MERGE + Delete Handling"| GOLD
    GOLD --> KPI
    JSON --> LLM
    LLM --> AI_DB
    AF -.->|"Orchestrates"| S3
    AF -.->|"Orchestrates"| STG
    AF -.->|"Orchestrates"| GOLD
    AF -.->|"Orchestrates"| LLM
    GOLD --> UI
    KPI --> UI
    AI_DB --> UI
