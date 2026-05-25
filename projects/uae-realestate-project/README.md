# 🏙️ UAE Real Estate Analytics Platform

> A end-to-end data engineering project built on **Microsoft Azure** and **Databricks** that turns raw property market data into actionable business intelligence — helping real estate teams identify top-performing areas, understand client behaviour, and close more deals.

---

## 🎯 What This Project Does (In Plain English)

Imagine a real estate company operating across Dubai, Abu Dhabi, and other UAE emirates. Every day, hundreds of property transactions happen, clients inquire about listings, agents conduct viewings, and buyers leave reviews. All of this data sits in different systems and is hard to make sense of.

This project **automatically collects, cleans, and transforms** all that raw data into clear business dashboards and reports — answering questions like:

- 📍 **Which areas in Dubai have the highest rental yields?**
- 🔥 **Which neighbourhoods are "hot" right now — fast-selling, high-demand?**
- 👤 **Who are our highest-value clients, and are they ready to buy again?**
- 🏆 **Which agents are closing the most deals and getting the best reviews?**
- 💬 **What are clients saying about us — and are those sentiments turning leads away?**

---

## 💼 Business Value Delivered

| Business Question | Answer Provided |
|---|---|
| Where should we focus our sales team? | Area-level demand scores, days-on-market, and market heat classification |
| Which clients are worth prioritising? | Client lifetime value tiers (Bronze → Platinum) and engagement scores |
| Are our agents performing? | Agent leaderboard with deal count, revenue, ratings, and conversion rates |
| What's hurting our reputation? | AI-powered sentiment analysis on client reviews |
| Is our pricing competitive? | Avg price per sqft, discount rates, and buyer budget alignment by area |

---

## 🏗️ How It's Built — The Data Journey

Data flows through **three stages** (called a Medallion Architecture):

```
Azure SQL Database          Azure Event Hub
(Historical Data)           (Live Inquiries)
        │                          │
        └──────────┬───────────────┘
                   ▼
           ┌──────────────┐
           │   BRONZE     │  Raw data as-is — exactly what came in
           │  (Stage 1)   │
           └──────┬───────┘
                  ▼
           ┌──────────────┐
           │   SILVER     │  Cleaned, validated, enriched with AI sentiment
           │  (Stage 2)   │
           └──────┬───────┘
                  ▼
           ┌──────────────┐
           │    GOLD      │  Business-ready dashboards & KPIs
           │  (Stage 3)   │
           └──────────────┘
```

### Stage 1 — Bronze (Raw Ingestion)
- Pulls property, client, agent, and transaction data from **Azure SQL Database**
- Streams **live client inquiries** in real time via **Azure Event Hub** (like a live feed)
- Data is stored exactly as received — no changes yet

### Stage 2 — Silver (Cleaning & Enrichment)
- Removes duplicates, fixes data types, and validates records
- Adds calculated fields (e.g. price per sqft, days on market, discount %)
- Runs **AI sentiment analysis** on client reviews (Positive / Neutral / Negative)

### Stage 3 — Gold (Business Intelligence)
Five ready-to-use business tables are produced:

| Table | What It Shows |
|---|---|
| **Market Summary** | Daily transactions, pricing, and inquiry volume by area |
| **Area Insights** | Rental yield, demand score, market heat, and payback years by neighbourhood |
| **Client 360** | Full client journey — inquiries → viewings → purchases, with LTV tier |
| **Agent Leaderboard** | Agent performance: deals closed, revenue generated, client ratings |
| **Review Insights** | Sentiment trends, top complaints, and satisfaction scores by area and agent |

---

## 🛠️ Technologies Used

| Tool | What It Does in This Project |
|---|---|
| **Azure Databricks** | The main platform where all data processing runs |
| **Delta Lake** | Reliable, fast storage for all data tables |
| **Apache Spark (PySpark)** | Processes large volumes of data in parallel |
| **Databricks DLT (Declarative Pipelines)** | Automated, self-healing data pipelines |
| **Azure SQL Database** | Source database for historical real estate records |
| **Azure Event Hub** | Real-time streaming of live client inquiry events |
| **Unity Catalog** | Central data governance and access control |
| **SQL & Python** | Languages used to write transformations and business logic |

---

## 📁 Project Structure

```
uae-realestate-project/
│
├── 00_synthetic_data/          # Scripts to generate realistic UAE market data
│   ├── data/                   # Sample CSV datasets (properties, clients, agents, etc.)
│   └── sql_setup/              # SQL scripts to set up the Azure SQL database
│
└── 01_pipelines/               # All data pipeline code
    ├── pipeline_ingest_eventhub.py     # Real-time inquiry stream (Bronze layer)
    ├── pipeline_config.json            # Pipeline configuration settings
    ├── 00_unity_catalog_setup.py       # One-time setup for data governance
    │
    └── pipeline_bronze_to_gold/
        ├── silver/                     # Data cleaning & enrichment
        │   ├── fact_transactions.py
        │   ├── fact_viewings.py
        │   └── fact_reviews.sql
        │
        └── gold/                       # Business intelligence tables
            ├── d_market_summary.py
            ├── d_area_insights.py
            ├── d_client_360.py
            ├── d_agent_leaderboard.py
            └── d_review_insights.py
```

---

## 🚀 Key Highlights for Recruiters

- ✅ **Real-time + batch processing** — handles both live streaming data and historical bulk data in a single platform
- ✅ **AI integration** — automated sentiment analysis on thousands of client reviews using Databricks AI functions
- ✅ **Production-grade architecture** — uses industry-standard Medallion Architecture adopted by companies like Airbnb, Netflix, and major banks
- ✅ **Cloud-native** — fully built on Microsoft Azure, the most widely adopted enterprise cloud platform
- ✅ **Business-first design** — every technical decision was made to answer a real business question, not just to use cool technology

---

## 👨‍💻 Author

**Shubham Mudliar**
📧 shubhammudliar27@gmail.com

---

> *This project was built as part of a Databricks Masterclass, demonstrating real-world data engineering skills on Azure.*
