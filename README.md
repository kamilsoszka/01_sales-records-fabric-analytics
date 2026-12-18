# Sales Records Fabric Analytics

[![CI](https://github.com/kamilsoszka/01_sales-records-fabric-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/01_sales-records-fabric-analytics/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-End--to--End%20Analytics-742774?logo=microsoft&logoColor=white)](https://www.microsoft.com/microsoft-fabric)
[![Power BI](https://img.shields.io/badge/Power%20BI-Direct%20Lake%20%26%20PBIR-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Python](https://img.shields.io/badge/Python-3.12%20%7C%20PySpark%20%7C%20chispa-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end Microsoft Fabric analytics engineering solution transforming a synthetic **10,000,000-row Parquet sales feed** and enriched multi-version budget/dimension CSVs into typed Delta tables, a hardened Direct Lake semantic model, a programmatically engineered PBIR dashboard, and an automated semantic-model governance solution — backed by a local `pytest` / `chispa` / `ruff` test suite and GitHub Actions CI.

> [!NOTE]
> All data is synthetic and built for data engineering, Direct Lake semantic modeling, PBIR automation, and data quality testing.

---

## Architecture

```mermaid
flowchart LR
    SP[SharePoint / OneDrive<br/>sales.parquet + 6 CSVs] --> CJ[CopyJob_1<br/>V-Order Overwrite]
    SP --> CP[Data Pipeline Copy<br/>Files/raw/sales.parquet]
    CJ --> FT[Fix_Sales_Records_Data_Types<br/>Idempotent Schema & Cast-Null Gate]
    CP --> FT
    FT --> DL[(SalesRecordsLakehouse<br/>7 Typed Delta Tables)]
    DL --> DQ[Validate_Analytics_Layer<br/>PK / Grain / 8 FKs / Arithmetic]
    DL --> SM[Sales Records Model<br/>Direct Lake + Calc Groups]
    SM --> RPT[Global Sales Performance Dashboard<br/>2-Page Coded PBIR]
    SM --> AUD[Audit_Sales_Records_Semantic_Model<br/>sempy Governance Tables]
    AUD --> HM[Semantic Model Health<br/>Model & Report]
    RPT -.-> API[GlobalSalesReport_Designer<br/>Fabric REST API Automation]
```

---

## Verified Lakehouse & Model Metrics (10M Schema)

| Table | Role | Grain | Rows | Columns |
|---|---|---|---:|---:|
| `dbo.sales` | Fact | One order line (`sales_key`) | 10,000,000 | 17 |
| `dbo.budget` | Fact | Month × Product × Region × Version | 204,316 | 16 |
| `dbo.date` | Dimension | Calendar day (`2021-01-01` – `2026-12-31`) | 2,191 | 22 |
| `dbo.product` | Dimension | Product SKU (`product_key`) | 240 | 24 |
| `dbo.geography` | Dimension | Country (`geography_key`) | 30 | 18 |
| `dbo.saleschannel` | Dimension | Channel (`sales_channel_key`) | 2 | 9 |
| `dbo.orderpriority` | Dimension | Priority (`order_priority_key`) | 4 | 8 |

### Reconciled Financial Totals (`2021-01-01` – `2026-11-26`)

| Dataset / Version | Rows | Revenue (USD) | Cost (USD) | Profit (USD) | Margin |
|---|---:|---:|---:|---:|---:|
| **Actual Sales (`dbo.sales`)** | 10,000,000 | $5,577,939,504.08 | $4,175,324,898.14 | $1,402,614,605.94 | 25.15% |
| **Budget — `Original`** | 102,158 | $5,629,938,372.16 | $3,869,342,766.26 | $1,760,595,605.90 | 31.27% |
| **Budget — `Q3_Reforecast`** | 102,158 | $5,632,325,752.25 | $3,869,941,394.95 | $1,762,384,357.30 | 31.29% |

---

## Engineering Hardening Implemented (v2.0.0)

- **Idempotent 10M Ingestion & Strict Type Enforcement:** `Fix_Sales_Records_Data_Types.Notebook` enforces exact Spark SQL contracts on both `Files/raw/sales.parquet` (10M rows) and all 6 CSV-sourced Delta tables (`budget`, `date`, `product`, `geography`, `saleschannel`, `orderpriority`), failing fast on cast-induced `NULL`s and enabling V-Order.
- **Real Data Quality Gate (`Validate_Analytics_Layer.Notebook`):** Verifies row/column contracts, primary key uniqueness, 4-column `budget` grain uniqueness, 8 foreign-key referential integrity joins (zero orphans), and arithmetic/domain invariants (`total_profit = total_revenue - total_cost`, `ship_date_key >= order_date_key`), persisting results to `dbo.analytics_layer_validation`.
- **Direct Lake Semantic Model Hardening (`Sales Records Model` & `Semantic Model Health`):**
  - Disabled Auto Date/Time (`__PBI_TimeIntelligenceEnabled = 0`) and marked `date` as `dataCategory: Time`.
  - Fixed budget version double-counting (`Selected Budget Version` defaulting to `"Original"` when unfiltered) and guarded cross-filtered dimension context via `[Budget Context OK]`.
  - Fixed percentage/factor formatting (removing incorrect `$` currency masks), hid surrogate/FK keys and raw numeric fact columns (`discourageImplicitMeasures` enabled on both models), and fixed `KPI Total Model Rows` in `Semantic Model Health` to return a numeric measure instead of text.
- **Programmatic PBIR Dashboard (`Global Sales Performance Dashboard`):**
  - **Page 1 — `Executive Overview`:** 4 slicers (`Year`, `Region`, `Item Type`, `Budget Version`), 5 KPI cards, quarterly `Revenue vs Budget` trend (`date[year_quarter]`), `Revenue & Profit by Region`, `Top 5 Products by Revenue`, and `Item Type Performance: Actual vs Budget` matrix.
  - **Page 2 — `Time Intelligence & Matrix`:** Dynamic `Metric Selection` and `Time Comparison` calculation-group slicers driving YoY/period comparison matrices alongside an `Item Type × Month` revenue heatmap.
- **Streamlined Fabric Notebooks & CI/CD:**
  - Replaced 16,000+ lines of duplicated scratchpad cells across `Audit_Sales_Records_Semantic_Model` and `GlobalSalesReport_Designer` with clean, context-aware scripts; removed working scratchpad `Export_Report_PBIR_Inventory.Notebook`.
  - Added `src/sales_analytics/` (`contracts.py`, `dq.py`, `pbip_validator.py`) with **15 positive & negative `pytest` + `chispa` tests**, `ruff` lint/format checks, and secret scanning in [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Repository Structure

```text
.
├── .github/workflows/ci.yml                     # Ruff, secret scan, PySpark/chispa & PBIP/TMDL tests
├── src/sales_analytics/
│   ├── contracts.py                             # 10M Lakehouse schema contracts, keys & FK graph
│   ├── dq.py                                    # Strict Spark schema enforcement & DQ invariants
│   └── pbip_validator.py                        # TMDL & PBIR structural + visual-binding validator
├── tests/                                       # 15 positive/negative unit & repo-artifact tests
├── CopyJob_1.CopyJob/                           # SharePoint CSV -> Lakehouse (V-Order, no truncation)
├── Load_Sales_Records.DataPipeline/             # Parallel CopyJob + Parquet copy -> Typing -> Refresh
├── Fix_Sales_Records_Data_Types.Notebook/       # Idempotent typing + cast-null gate for all 7 tables
├── Validate_Analytics_Layer.Notebook/           # PK/FK/grain/arithmetic DQ gate -> Delta log
├── Audit_Sales_Records_Semantic_Model.Notebook/ # sempy metadata audit -> 4 health Delta tables
├── GlobalSalesReport_Designer.Notebook/         # Parameterized Fabric REST API PBIR automation
├── Sales Records Model.SemanticModel/           # Direct Lake star schema + Calculation Groups
├── Global Sales Performance Dashboard.Report/   # 2-page PBIR executive & time-intelligence report
├── Semantic Model Health.SemanticModel/         # Direct Lake model over semantic audit tables
├── Semantic Model Health Report.Report/         # 2-page model governance report
├── SalesRecordsLakehouse.Lakehouse/             # Lakehouse definition & ALM settings
├── pyproject.toml
├── SECURITY.md
└── LICENSE
```

---

## Local Verification & CI

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
ruff check .
ruff format --check .
pytest -v
python -m sales_analytics.pbip_validator
```

---

## Known Limitations & Operational Notes

- **Synthetic Data & External Source Generation:** The 10M-row Parquet and enriched CSV files are synthetic and generated externally before SharePoint/OneDrive ingestion; the upstream generator script is not stored in this repository.
- **Standalone Validation Step:** `Validate_Analytics_Layer.Notebook` is versioned and hardened in Git, and can be wired after `Fix_Sales_Records_Data_Types` inside `Load_Sales_Records.DataPipeline` in Fabric UI (Fabric pipeline item references require workspace-resolved artifact GUIDs).
- **Direct Lake `_Measures` Container:** `_Measures` uses a single-row calculated container (`mode: import`), while all 7 analytical fact and dimension tables use `mode: directLake`.
- **Visual Assets:** Legacy screenshots in `docs/images/` and `Sales-Records-Fabric-Analytics-Presentation.pptx` reflect earlier `v1.x` iterations and should be refreshed from the live Fabric workspace after syncing `v2.0.0`.
- **Trial Capacity & Connections:** Developed on Microsoft Fabric Trial capacity; SharePoint/OneDrive connections and workspace capacity bindings must be configured outside Git.

---

## License

This project is licensed under the [MIT License](LICENSE).
