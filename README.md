# Sales Records Fabric Analytics

[![CI](https://github.com/kamilsoszka/01_sales-records-fabric-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/01_sales-records-fabric-analytics/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-End--to--End%20Analytics-742774?logo=microsoft&logoColor=white)](https://www.microsoft.com/microsoft-fabric)
[![Power BI](https://img.shields.io/badge/Power%20BI-Direct%20Lake%20%26%20PBIR-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Python](https://img.shields.io/badge/Python-3.12%20%7C%20PySpark%20%7C%20chispa-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end Microsoft Fabric analytics engineering solution transforming a synthetic **10,000,000-row Parquet sales feed** and multi-version budget and dimension CSVs into typed Delta tables, a Direct Lake star-schema semantic model, a 100% code-defined PBIR executive dashboard, and a standalone semantic-model governance solution — backed by `pytest`/`chispa`/`ruff` checks and GitHub Actions CI.

![Global Sales Performance Dashboard](docs/images/global-sales-performance-dashboard.png)

> [!NOTE]
> All data is synthetic and intended for data engineering, Direct Lake semantic modeling, PBIR automation, and data quality testing.

---

## Executive Insights & Reconciled Metrics

The dashboard answers four commercial questions across **2021–2026**:
1. **Top-line attainment:** How do actual sales track against `Original` and `Q3_Reforecast` budgets by quarter and product category?
2. **Margin discipline:** Where does realized gross margin diverge from budget targets?
3. **Regional & SKU concentration:** Which geographies and products drive revenue and profit?
4. **Time intelligence:** How do Revenue, Cost, Profit, and Units change YoY across product lines?

| Dataset / Version | Date Coverage | Rows | Revenue (USD) | Cost (USD) | Profit (USD) | Margin |
|---|---|---:|---:|---:|---:|---:|
| **Actual Sales (`dbo.sales`)** | `2021-01-01` – `2026-11-26` | 10,000,000 | $5,577,939,504.08 | $4,175,324,898.14 | $1,402,614,605.94 | 25.15% |
| **Budget — `Original`** | `2021-01` – `2026-12` | 102,158 | $5,629,938,372.16 | $3,869,342,766.26 | $1,760,595,605.90 | 31.27% |
| **Budget — `Q3_Reforecast`** | `2021-01` – `2026-12` | 102,158 | $5,632,325,752.25 | $3,869,941,394.95 | $1,762,384,357.30 | 31.29% |

**Analytical takeaway:** Even with December 2026 incomplete (actuals end on `2026-11-26`), revenue reaches **99.08%** of the full-year `2021–2026` `Original` budget ($5.58B vs $5.63B, `-0.92%`). Realized profit margin (**25.15%**) trails the **31.27%** budget margin by **6.12 pp** ($1.40B vs $1.76B profit) because actual cost (**$4.18B**) exceeds the **$3.87B** budget cost by **+7.91%** (`+$306.0M`), confirming cost structure—rather than top-line volume—as the primary variance driver. Meanwhile, `Q3_Reforecast` differs from `Original` by only **+0.04%** in budgeted revenue (`+$2.39M`), keeping full-year targets nearly identical across versions.

---

## Architecture

```mermaid
flowchart LR
    SP[SharePoint / OneDrive<br/>sales.parquet + 6 CSVs] --> CJ[CopyJob_1<br/>V-Order Overwrite]
    SP --> CP[Load_Sales_Records Pipeline<br/>Copy Files/raw/sales.parquet]
    CJ --> FT[Fix_Sales_Records_Data_Types<br/>Idempotent Typing & Cast-NULL Gate]
    CP --> FT
    FT --> DL[(SalesRecordsLakehouse<br/>7 Typed Delta Tables)]
    DL --> SM[Sales Records Model<br/>Direct Lake + Calc Groups]
    SM --> RPT[Global Sales Performance Dashboard<br/>2-Page Coded PBIR]
    DL -.->|run manually post-load| DQ[Validate_Analytics_Layer<br/>PK / Grain / 8 FKs / Arithmetic]
    SM -.->|run manually for audit| AUD[Audit_Sales_Records_Semantic_Model<br/>sempy Governance Tables]
    AUD --> HM[Semantic Model Health<br/>Model & Report]
    RPT -.-> API[GlobalSalesReport_Designer<br/>Fabric REST API Automation]
```

![Fabric Data Pipeline](docs/images/02_fabric_pipeline.png)

---

## Lakehouse Schema & Input Feed Contracts

| Table | Role | Grain | Rows | Columns |
|---|---|---|---:|---:|
| `dbo.sales` | Fact | One order line (`sales_key`) | 10,000,000 | 17 |
| `dbo.budget` | Fact | Month × Product × Region × Version | 204,316 | 16 |
| `dbo.date` | Dimension | Calendar day (`2021-01-01` – `2026-12-31`) | 2,191 | 22 |
| `dbo.product` | Dimension | Product SKU (`product_key`) | 240 | 24 |
| `dbo.geography` | Dimension | Country (`geography_key`) | 30 | 18 |
| `dbo.saleschannel` | Dimension | Sales channel (`sales_channel_key`) | 2 | 9 |
| `dbo.orderpriority` | Dimension | Order priority (`order_priority_key`) | 4 | 8 |

### Input Feed Schema & Control Sums (`Documents/sales-records`)

- **`sales.parquet`** (15 source columns, **10,000,000 rows**): `sales_key`, `order_id`, `order_date_key`, `ship_date_key`, `product_key`, `geography_key`, `sales_channel_key`, `order_priority_key`, `units_sold`, `net_unit_price_usd`, `unit_cost_usd`, `net_revenue_usd`, `net_profit_usd`, `profit_margin_pct`, `delivery_days`.
  - **Transformation (`15 -> 17` columns in `Fix_Sales_Records_Data_Types.Notebook`):** renames `net_unit_price_usd -> unit_price`, `net_revenue_usd -> total_revenue`, and `net_profit_usd -> total_profit`, and derives two additional `decimal(18,2)` columns: `total_cost = net_revenue_usd - net_profit_usd` and `unit_margin = net_unit_price_usd - unit_cost_usd`.
  - **Control sums:** `SUM(units_sold) = 145,543,289`, `SUM(net_revenue_usd) = $5,577,939,504.08`, `SUM(net_profit_usd) = $1,402,614,605.94`, `MIN(order_date_key) = 20210101`, `MAX(order_date_key) = 20261126`.
- **6 Dimension & Budget CSVs** (`budget.csv`: 204,316 rows, `date.csv`: 2,191 rows, `product.csv`: 240 rows, `geography.csv`: 30 rows, `saleschannel.csv`: 2 rows, `orderpriority.csv`: 4 rows): ingested by `CopyJob_1` (`applyVOrder: true`, `allowDataTruncation: false`) and strictly typed by `Fix_Sales_Records_Data_Types.Notebook`.

---

## Core Engineering Design

- **Idempotent Typing with a Cast-NULL Gate:** `Fix_Sales_Records_Data_Types.Notebook` reads `Files/raw/sales.parquet` and all 6 CSV-sourced Delta tables, enforces Spark SQL types, and fails fast if casting introduces any `NULL` values or row counts deviate from expected contracts.
- **Standalone Data Quality Gate (`Validate_Analytics_Layer.Notebook`):** Run manually post-load to verify primary key uniqueness, 4-column `budget` grain `(budget_month_key, product_key, region, budget_version)`, all 8 foreign-key joins (zero orphans), and arithmetic invariants (`total_profit = total_revenue - total_cost`, `ship_date_key >= order_date_key`), writing evidence to `dbo.analytics_layer_validation`.
- **Direct Lake Semantic Layer (`Sales Records Model`):**
  - Explicit measures in `_Measures` with `discourageImplicitMeasures`, Auto Date/Time disabled (`__PBI_TimeIntelligenceEnabled = 0`), `date` marked `dataCategory: Time`, and hidden surrogate/FK keys (`summarizeBy: none`).
  - Version-scoped budget measures (`Selected Budget Version` defaulting to `"Original"` when unfiltered) prevent double-counting across `Original` and `Q3_Reforecast`, while `[Budget Context OK]` blocks invalid cross-filtering from `geography`, `saleschannel`, and `orderpriority`.
  - Calculation Groups (`Metric Selection` and `Time Comparison`) support dynamic metric switching and YoY comparisons.
- **Programmatic PBIR Reporting & Governance:**
  - `Global Sales Performance Dashboard.Report` delivers two code-defined pages: `Executive Overview` (4 slicers, 5 KPI cards, quarterly `Revenue vs Budget` trend over `date[year_quarter]`, regional & Top-5 product charts, and `Item Type` Actual-vs-Budget matrix) and `Time Intelligence & Matrix` (Calculation Group matrix + monthly item-type heatmap).
  - `Audit_Sales_Records_Semantic_Model.Notebook` writes `sempy.fabric` metadata into 4 governance Delta tables powering `Semantic Model Health.SemanticModel` and `Semantic Model Health Report.Report`.

![Semantic Model Health KPI Overview](docs/images/semantic-model-health-kpi-overview.png)

---

## Microsoft Fabric Deployment & Execution

1. **Create Workspace & Lakehouse:** Create a Fabric workspace and a Lakehouse named `SalesRecordsLakehouse`.
2. **Stage Source Files:** Upload `sales.parquet` and the 6 CSVs to SharePoint/OneDrive `Documents/sales-records` and configure the SharePoint + Lakehouse connections.
3. **Sync Definitions:** Connect the workspace to Git (`main`) and run **Source control -> Update all** to deploy all 11 Fabric items.
4. **Run Ingestion Pipeline:** Execute `Load_Sales_Records.DataPipeline` (`CopyJob_1` + `Copy_sales_parquet` -> `Fix_Sales_Records_Data_Types` -> `Sales Records Model` refresh).
5. **Run Validation & Audit:** Manually run `Validate_Analytics_Layer.Notebook` and `Audit_Sales_Records_Semantic_Model.Notebook`.
6. **Refresh Governance Report:** Refresh `Semantic Model Health` and inspect both Power BI reports.

---

## Local Verification & CI

### Prerequisites
- **Python 3.12**
- **Java 17** (required by `pyspark>=3.5.3,<4.0.0`, e.g., `openjdk-17-jre-headless` locally or Temurin 17 in CI)

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -e ".[dev]"

ruff check .
ruff format --check .
pytest -v
python -m sales_analytics.pbip_validator
```

GitHub Actions (`.github/workflows/ci.yml`) runs `ruff check`, `ruff format --check`, hardcoded secret/token scanning, and all **15** `pytest` + `chispa` + PBIR/TMDL validation tests on every push and pull request.

---

## Repository Structure

```text
.
├── .github/workflows/ci.yml                     # Ruff, secret scan, PySpark/chispa & PBIR/TMDL CI
├── src/sales_analytics/
│   ├── contracts.py                             # 10M Lakehouse schema contracts, keys & FK graph
│   ├── dq.py                                    # Strict Spark schema enforcement & DQ invariants
│   └── pbip_validator.py                        # TMDL & PBIR structural + visual-binding validator
├── tests/                                       # 15 positive/negative DQ & PBIR/TMDL tests
├── CopyJob_1.CopyJob/                           # SharePoint CSV -> Lakehouse (V-Order, no truncation)
├── Load_Sales_Records.DataPipeline/             # Parallel CopyJob + Parquet copy -> Typing -> Refresh
├── Fix_Sales_Records_Data_Types.Notebook/       # Idempotent typing + cast-NULL gate for all 7 tables
├── Validate_Analytics_Layer.Notebook/           # Standalone PK/FK/grain/arithmetic DQ gate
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

## Known Limitations

- **External Source Generation:** The 10M-row synthetic dataset is generated outside Git; the input schema and control sums above specify the exact contract required to reproduce or substitute the feed.
- **Manual Post-Load Audits:** `Validate_Analytics_Layer.Notebook` and `Audit_Sales_Records_Semantic_Model.Notebook` run standalone after `Load_Sales_Records.DataPipeline` rather than as pipeline activities (Fabric pipeline notebook steps require workspace-specific item GUIDs).
- **Direct Lake `_Measures` Container:** `_Measures` uses a single-row calculated container (`mode: import`), while all 7 analytical fact and dimension tables run in `mode: directLake`.
- **Supporting Assets:** `Sales-Records-Fabric-Analytics-Presentation.pptx` and secondary images under `docs/images/` should be refreshed if aligning presentation slides with the current 10M layout.
- **Trial Capacity:** Built on Microsoft Fabric Trial capacity; SharePoint connections and workspace bindings must be configured outside Git.

---

## License

This project is licensed under the [MIT License](LICENSE).
