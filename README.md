# Consumer Complaints About Financial Products

An end-to-end data pipeline over the **CFPB Consumer Complaint Database**. It runs **Python → Snowflake → dbt → Streamlit**, and **Airflow** orchestrates it daily.

The pipeline backfills every complaint received since 2026-01-01. Each day it re-pulls the most recent 30 days to pick up complaints that CFPB publishes late. dbt models the data into a star schema and aggregated marts, and a Streamlit dashboard explores them.

---

## Business questions

1. Which financial products and companies receive the most consumer complaints, and how is volume changing?
2. What do consumers complain about, and which issues are rising?
3. Which companies fail to respond to complaints on time?
4. How do complaint rates differ by state once population is accounted for?


---

## Data source

- **API:** `https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/`
- **Fields loaded (15):** `complaint_id, date_received, date_sent_to_company, product, sub_product, issue, sub_issue, company, state, zip_code, submitted_via, company_response, company_public_response, timely, tags`.
- **Scope:** all products, complaints received **2026-01-01 → today**
- **Publication delay:** CFPB publishes a complaint only after the company responds or after 15 days. The most recent ~30 days are therefore incomplete, and the pipeline re-pulls them every day.

---

## Architecture

```mermaid
flowchart LR
    A[CFPB Complaint API] -->|Python: requests, search_after paging| B[(Snowflake RAW<br/>RAW_COMPLAINTS<br/>LOAD_AUDIT)]
    B -->|dbt staging| C[stg_complaints]
    C -->|dbt star schema| D[dim_companies<br/>dim_products<br/>dim_date<br/>fct_complaints]
    D -->|dbt marts| E[(Snowflake ANALYTICS<br/>mart_*)]
    E --> F[Streamlit dashboard]
    G[Airflow / Astro CLI<br/>daily 18:00 UTC] -.orchestrates.-> A
    G -.-> C
```

---

## Pipeline design

### 1. Extract & load — Python ([`include/scripts/cfpb_pipeline.py`](include/scripts/cfpb_pipeline.py))

- Pages through the API 10,000 rows at a time (`search_after`), with automatic retries.
- Writes each batch to a stage table, then **MERGEs on `complaint_id`** into `RAW.RAW_COMPLAINTS`, so re-runs never create duplicates.
- Logs every loaded month to `RAW.LOAD_AUDIT`, which decides the next window:
  - **First run:** backfill from `CFPB_START_DATE` 
  - **Daily runs:** re-pull the last 30 days


### 2. Transform — dbt ([`include/cfpb_dbt/`](include/cfpb_dbt/))

| Layer | Models | Purpose |
|---|---|---|
| Staging | `stg_complaints` (view) | Clean types, fill nulls, add flags, de-duplicate |
| Star schema | `dim_companies`, `dim_products`, `dim_date`, `fct_complaints` (incremental) | One row per complaint, linked to company, product and date |
| Marts | `mart_company_performance`, `mart_issue_monthly`, `mart_state_monthly`, `mart_daily_volume` | Monthly / daily counts that power the dashboard |
| Seed | `state_population` | 2025 Census population, for complaints per 100K residents |

- Marts store only counts; rates are calculated in the dashboard after filtering, so they stay correct for any filter.


### 3. Orchestration — Airflow ([`dags/cfpb_pipeline_dag.py`](dags/cfpb_pipeline_dag.py))

`create_tables → extract_load_cfpb → dbt_seed → dbt_run → dbt_test → verify_snowflake`, daily at 18:00 UTC. 

---

## Dashboard ([`streamlit_app/`](streamlit_app/))

Sidebar filters, applied to every tab:

- **Month range**
- **Product groups**
- **Exclude credit reporting:** on by default. Credit reporting is about >90% of complaints and would otherwise hide every other product.

| Tab | Contents |
|---|---|
| **Overview & Trends** | KPIs (total complaints, companies, 3-month growth); monthly volume by product group with the incomplete period shaded; weekday × month heatmap |
| **Companies** | Sortable table of the top 100 companies (share, 3-month growth, timely rate, main product); least timely companies; single-company drill-down |
| **Issues** | Top issues overall or for a selected product; fastest-rising issues (last 3 complete months vs the prior 3) |
| **Geography** | US choropleth (complaints per 100K residents, or total); state drill-down with product mix |


---

## Repository structure

```
cfpb-complaints-pipeline/
├── dags/cfpb_pipeline_dag.py          # Airflow DAG
├── include/
│   ├── scripts/cfpb_pipeline.py       # API extract + Snowflake load (used by Airflow and the CLI)
│   ├── sql/create_tables.sql          # RAW schema DDL
│   └── cfpb_dbt/                      # dbt project (models, seeds, tests, profiles.yml via env vars)
├── streamlit_app/                     # Dashboard (app.py, data.py, .streamlit/)
├── snowflake/validation_queries.sql   # Manual checks in a Snowflake worksheet
├── tests/                             # Window-logic unit tests + DAG integrity tests
├── Dockerfile, requirements.txt       # Astro Runtime image + Python dependencies
└── .env.example                       # Configuration template (copy to .env)
```

---

## How to run

**Prerequisites:**

- Docker Desktop
- [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- A Snowflake account with **key-pair authentication** for your user

### 1. Configure

```bash
cp .env.example .env  # fill in SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, role, warehouse
cp /path/to/your/rsa_key.p8 include/rsa_key.p8
```

| Variable | Meaning |
|---|---|
| `SNOWFLAKE_*` | Connection settings; the database `CFPB_DB` is created automatically |
| `CFPB_START_DATE` | First date to load (e.g. `2026-11-01` for a quick test, `2026-01-01` for the full backfill) |
| `CFPB_LOOKBACK_DAYS` | Days re-pulled on each daily run (default `30`) |

### 2. Run the pipeline

```bash
astro dev start  # builds the image; prints the Airflow UI URL
```

1. In the Airflow UI, unpause **`cfpb_complaints_pipeline`**.
2. Trigger a **single run**. The first run backfills from `CFPB_START_DATE`, and later runs are incremental.

Optional checks inside the container (`astro dev bash`):

```bash
python include/scripts/cfpb_pipeline.py --dry-run     # API only: prints monthly counts and a sample row
python include/scripts/cfpb_pipeline.py --init-only   # creates the database, schemas and raw tables
cd include/cfpb_dbt && dbt debug --profiles-dir .     # checks the dbt connection
```


### 3. Run the dashboard

```bash
cd streamlit_app
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .streamlit/secrets.toml.example .streamlit/secrets.toml
streamlit run app.py                                         
```

The dashboard reads directly from Snowflake, so Airflow does not need to be running.

---

## Limitations

- **Recent data is incomplete:** the last ~30 days are still being published by CFPB, so they are shaded in charts and excluded from growth and timely calculations.
- **Timely flag after 30 days:** complaints are no longer refreshed once they fall outside the 30-day lookback, but a small share of `timely` values flip to "No" later. The timely rate may therefore be slightly overstated for recent months.