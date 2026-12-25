# Cameroon Food Import Risk Intelligence

Measuring which staple foods Cameroon is most exposed to if imports are disrupted — an end-to-end data-engineering and analytics project on Databricks: FAOSTAT and UN Comtrade data flow through a Bronze → Silver → Gold medallion pipeline, get scored into a product-level import-risk model, and surface in an 8-page AI/BI dashboard.

## Background

Cameroon depends heavily on imports for its staple cereals, oils and animal proteins. This project tracks 10 staple product groups — wheat, wheat flour, maize, rice, sugar, palm oil, soybean oil, poultry meat, fish, and dairy — and answers one question: **for each product, how exposed is Cameroon if its import supply is disrupted?**

Exposure is measured with a composite risk score per product per rolling 5-year window, combining three dimensions:

* **Import dependency** — how much of domestic supply comes from abroad
* **Supplier concentration** — Herfindahl-Hirschman Index (HHI) across partner countries
* **Supply volatility** — coefficient of variation of yearly import value

## Data Architecture

The project follows a Bronze → Silver → Gold medallion architecture in Databricks, in the catalog `cameroun_trade` (schemas `bronze`, `silver`, `gold`, `quality`). A Lakeflow Spark Declarative Pipeline (`Cameroun_trade_pipeline`) recomputes all layers, and a scheduled Lakeflow Job (`Cameroun_trade_refresh`) chains the Comtrade extraction and a full pipeline update.

### Bronze Layer — Raw Data Ingestion

* **FAOSTAT bulk CSVs** (landed in the UC volume `cameroun_trade/landing/comtrade_landing/Faostat`):
  * Food Balance Sheets — 5.4M rows, 219 areas, 2010–2024
  * Detailed Trade Matrix — 52.4M rows, 1986–2024 (8.5 GB)
  * Consumer Price Indices — 266K rows, monthly, 2000–2026
* **UN Comtrade API** (`Un_comtrade_api/un_comtrade_api_call`): Cameroon as reporter (code 120), import flow, 10 HS codes (1001, 1006, 1005, 1701, 1511, 1507, 0303, 0207, 0402, 1101), 2015–2023. The API key is read from the `comtrade` secret scope; the extraction loop is resumable (skips already-landed files, writes per-run manifests).

### Silver Layer — Cleaning & History

Each domain is cleaned and tracked with SCD2 history tables via `create_auto_cdc_from_snapshot_flow`:

* M49 codes stripped of Excel apostrophe artifacts; FAOSTAT item-code prefixes removed
* Comtrade `partnerCode = 0` (World totals) excluded to avoid double counting; units normalized (kg vs tonnes, thousand-person populations)
* Four silver domains: Comtrade imports, food balance, CPI, detailed trade matrix — each with a companion SCD2 table

### Gold Layer — Star Schema

* **Dimensions**: `dim_country` (285 rows, with source-presence and aggregate flags), `dim_product` (10 products mapped to FAOSTAT FBS item codes), `dim_period` (357 annual + monthly periods)
* **Facts**: `fact_imports` (1,570 rows, $9.2B, 111 partners), `fact_food_balance` (373,566 rows), `fact_prices` (65,108 rows), `fact_population` (3,198 rows)
* **Deliverable**: `fact_product_risk` — 50 rows (5 windows × 10 products) with the composite risk score

## The Risk Model

    risk_score = 0.4 × min(import_dependency, 1)
               + 0.4 × supplier_hhi
               + 0.2 × min(instability_cv, 0.5) / 0.5

Bands: Low < 0.33 ≤ Medium < 0.66 ≤ High, computed for each 5-year window ending 2019–2023.

## Analytics Dashboard

An 8-page AI/BI dashboard ("Cameroun_trade_dependency") reads the gold tables only.

### 1. Executive Risk Overview

Ranking of all 10 products by risk score for the latest window, band KPIs, per-component "why risky" breakdowns, 5-window risk trend, and a dependency-vs-concentration scatter.

![Executive Risk Overview]([docs/screenshots/01_executive_risk_overview.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-09-12.png))

### 2. Trade & Suppliers

Supplier base per product: top suppliers (with unspecified "(nes)" entries flagged), supplier count and HHI trends, and a supplier-movement table showing which partners are newly observed, active throughout, or no longer reported.

![Trade & Suppliers]([docs/screenshots/02_trade_suppliers.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-04-30.png))

### 3. Food Security & Domestic Supply

FAO balance-sheet view for Cameroon: calories and protein per capita from the staples, production vs imports vs domestic supply, nutrition-at-risk table, stock variation and post-harvest losses.

![Food Security]([docs/screenshots/03_food_security.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-08-44.png))

### 4. Price Pressure Monitor

Cameroon CPI rebased to 2015 = 100: food vs general index gap, monthly food inflation, import spending overlaid on food inflation, and country comparisons.

![Price Pressure]([docs/screenshots/04_price_pressure.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-08-23.png))

### 5. Import Trends & Instability

Customs mirror data: import value and weight by product, 5-year import volatility (CV), and a customs-vs-balance-sheet cross-check that exposes informal or unrecorded inflows.

![Import Trends]([docs/screenshots/05_import_trends.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-08-07.png)docs/screenshots/05_import_trends.png)

### 6. Trade Flows

Geographic view: choropleth of import value by partner country, supplier share and value rankings for the selected product.

![Trade Flows]([docs/screenshots/06_trade_flows.png](https://github.com/diallisouleyman78-droid/Cameroun-trade/blob/a92273d6d2a6b6f85c9dd2bf41d0d4970a357825/Screenshot%20from%202026-12-25%2022-07-51.png))

### 7. Market Monitor

Trade unit value (import value ÷ net weight) per product-year: latest level, year-over-year change, volatility ranking, a 2015 = 100 indexed comparison across products, and explicit series caveats.

![Market Monitor](docs/screenshots/07_market_monitor.png)

### 8. Production & Trade Balance

Multi-country FAO context: Cameroon's production, imports, exports and import-dependency proxy per product, alongside largest global producers and a production-growth vs dependency scatter of ~180 real countries (FAO regional aggregates excluded).

![Production & Trade Balance](docs/screenshots/08_production_trade_balance.png)

## Key Findings (2019–2023 window unless noted)

* **Wheat flour is the riskiest staple** (score 0.64) — import dependency above 100% (re-exports inflate it), moderate concentration, steady imports.
* **Maize and poultry look safe on dependency but are dangerously concentrated**: Argentina supplies ~80% of maize imports (HHI 0.66), France ~82% of poultry (HHI 0.69).
* **Rice, the biggest import by value, has a structural traceability problem**: Thailand shipped ~35% of 2023 imports, but ~55% came from unspecified "(nes)" areas — untraceable sourcing is itself a risk.
* **Fish and dairy are the most resilient** (Low band): 58 and 48 partner countries respectively, HHI below 0.15.
* **Food inflation has outpaced general inflation**: food CPI +69% vs general +40% since 2015.
* Staples still deliver ~1,206 kcal/capita/day in 2023; imports reached 2.7M tonnes, while 343K tonnes were lost post-harvest.

## Repository Structure

    Cameroun-trade/
    ├── README.md
    ├── Setup/                      # catalog, schemas, secrets, S3 access
    ├── Un_comtrade_api/            # resumable Comtrade API extraction notebook
    ├── Cameroun_trade_pipeline/
    │   ├── Source_to_bronze/       # raw ingestion (Comtrade, FBS, TDM, CPI)
    │   ├── bronze_to_silver/       # cleaning + SCD2 (4 domains)
    │   ├── silver_to_gold/         # 3 dimensions + 5 facts + risk model
    │   └── Cameroun_trade_refresh.dbjob.json   # job: extract → pipeline update
    └── docs/screenshots/           # dashboard screenshots used in this README

## Getting Started

1. **Secrets**: create secret scope `comtrade` with key `api-key` (UN Comtrade subscription key).
2. **Pipeline**: attach the files under `Cameroun_trade_pipeline/` to a Lakeflow pipeline targeting catalog `cameroun_trade`; run it to build bronze → silver → gold.
3. **Extraction**: run `Un_comtrade_api/un_comtrade_api_call` (or the `Cameroun_trade_refresh` job, which chains extraction and pipeline update).
4. **Dashboard**: open the AI/BI dashboard in the workspace; it queries `cameroun_trade.gold` directly.

## Data Caveats

* 2024 Comtrade pulls returned empty (annual data not yet published at extraction time) — the effective analysis window is 2015–2023.
* Comtrade data uses the mirror-data workaround (Cameroon reported as partner), so partner attribution has gaps; "(nes)" aggregates total roughly $774M.
* FAOSTAT's published import-dependency ratio is null for many items — the dashboard uses imports ÷ domestic supply as a proxy and labels it as such.
* Trade unit value is a proxy (value ÷ net weight), reflecting product mix, valuation and transport costs — not a market price.
* FAO regional aggregates (World, Africa, SIDS, …) are excluded from cross-country views via `dim_country.in_trade_matrix`.

## Roadmap

* Pull 2024/2025 Comtrade data once published (delete the empty 2024 landing stubs first)
* Add World Bank benchmark price series for monthly real prices
* Add harvested area and yield data for supply-side depth
* Pipeline observability page from `system.lakeflow` and bronze ingest timestamps
* Publish the dashboard with an email refresh schedule
