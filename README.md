# Infrastructure Supply Chain Finance Platform

A data platform for the finance team that pays for data-center hardware. It takes purchase orders, goods receipts, supplier invoices, FX rates and the CapEx plan, and turns them into the numbers finance closes the month on:

- three-way match exceptions
- the GRNI (received, not invoiced) accrual
- CapEx vs. plan, split into volume and price
- the CapEx rate (cost per unit) vs. the plan rate, as the input to rate planning
- depreciation
- supplier on-time delivery

It is built the way it would run on AWS. PySpark jobs (Glue) write a bronze/silver/gold lake on S3. Every silver partition is audited before it is published, gold loads to Redshift, and Step Functions runs it all. On top sit a governed metric catalog and a small tool that lets an AI agent query finance metrics without writing free-form SQL. Access is enforced per role, so an operations user only sees their own region and no supplier pricing.

> **All data is simulated** by `scripts/generate_data.py` (8 regions, 40 suppliers, 6 hardware categories, Jan 2025 to Nov 2026). It is not AWS or Amazon data. The generator plants the problems real procurement feeds have, so the tests can prove the pipeline catches each one.

![Architecture](docs/images/architecture.png)

## What it found
Full readout: [docs/readout.md](docs/readout.md).

| Area | Result |
|---|---|
| Data quality | 60 re-sent duplicate invoice lines removed. One invoice file with negative prices quarantined before it reached gold. A 3-day FX feed outage filled with the last known rate and flagged. A corrected receipts file replaced its partition instead of doubling it. |
| Three-way match | 184 PO lines to work: 116 billed over the 2% price tolerance, 40 invoiced but never received, 25 over-received, 3 billed for more than was received. |
| GRNI accrual (Nov 2026) | $1.06B received, not invoiced. $719M is older than 90 days, and $321M of it is the quarantined June invoice file. |
| CapEx vs. plan | $6.83B actual vs. $6.67B plan. Volume came in $533M under plan; price came in $689M over. The overrun is a price problem. |
| CapEx rate | The plan assumes unit costs fall about 1% a quarter. At actual mix, cost per unit was 1.4% above plan in Q1 2025 and 18.7% above by Q4 2026, in every category. FX explains only $17M. Next year's rates should start from actuals. |
| Query performance | The GRNI accrual query was rewritten from a range join to a per-line month spine with running totals: 2.7x faster at 10x data volume, with identical results ([docs/performance.md](docs/performance.md)). |
| Supplier delivery | 79% on time. A late-delivery model reaches AUC 0.70 on 2026 orders, but so does the supplier's own history alone. Shipping the simpler rule is the honest call. |

![CapEx bridge](docs/images/capex-bridge.png)
![CapEx rate](docs/images/capex-rate.png)
![GRNI aging](docs/images/grni-aging.png)
![Match exceptions](docs/images/match-exceptions.png)

## How it works
| Layer | What happens | Code |
|---|---|---|
| Landing | Monthly CSV drops per source, like an ERP extract to S3 | `scripts/generate_data.py` |
| Bronze | Typed, explicit schemas, partitioned by month, `_source_file` and `_ingested_at` on every row. Re-runs and re-deliveries overwrite their partition, so loads are idempotent. | `pipeline/bronze.py` |
| Silver | FX forward-filled over a daily calendar, amounts converted to USD, duplicate invoice lines removed. Written to staging first. | `pipeline/silver.py` |
| Audit | Rules in `rules/silver_rules.yaml` (keys present and unique, positive prices and quantities, FX converted, no orphan invoice lines) run per partition. Blocking failures go to quarantine; everything else is published. The same rules are in Glue Data Quality DQDL in `rules/silver_rules.dqdl`. | `pipeline/silver.py` |
| Gold | Five Spark SQL models | `sql/gold/` |
| Serve | Redshift DDL with distribution and sort keys, and a COPY procedure | `infra/redshift_ddl.sql` |
| Orchestrate | Step Functions: bronze → silver + audit → branch on quarantine → gold → Redshift → notify | `infra/step_functions.asl.json` |
| Govern | 10 certified metrics with their table, formula, time column and allowed dimensions | `catalog/metrics.yaml` |
| Secure | Roles with metric grants, hidden dimensions (supplier pricing) and row filters (region). A row filter that can't be applied refuses the query rather than returning everything. In AWS these map to Lake Formation grants, column exclusions and data cell filters. | `catalog/access_policies.yaml` |
| AI access | `query_metric()` builds SQL only from the catalog and refuses unknown metrics, dimensions or anything the caller's role can't see. The role is bound by the application (`tool_for(role)`), never chosen by the model. Ships with a JSON tool schema for an LLM agent. | `agent/finance_data_tool.py` |
| Document | Data dictionary generated from the live tables plus business definitions; the build fails if a column is undefined | `scripts/data_dictionary.py`, [docs/data_dictionary.md](docs/data_dictionary.md) |
| Tune | Query plans and timings for the slowest model, before and after, at 1x, 5x and 10x volume | `scripts/profile_gold.py`, [docs/performance.md](docs/performance.md) |

### Gold models (six)
- **`fct_three_way_match`**: one row per PO line, comparing ordered, received and billed quantities and the billed price against the PO price. Each line gets one status, in priority order.
- **`fct_grni_monthly`**: at every month end, the value received but not yet invoiced, by PO line, with aging buckets. This is the accrual finance books.
- **`fct_capex_vs_plan`**: actual spend vs. plan by month, region and category, split into volume variance and price variance. Plan + volume + price = actual, to the cent.
- **`fct_capex_rate_quarterly`**: actual cost per unit vs. the plan rate by quarter and category, with the part explained by FX on EUR and JPY purchase orders.
- **`fct_depreciation_monthly`**: straight-line from the in-service date (receipt + 21 days), over 72 months for servers, 60 for networking and storage, 120 for power, cooling and racks.
- **`fct_supplier_delivery`**: on time means received within 3 days of the promised date.

## Run it
Needs Java 11+ for Spark.
```bash
pip install -r requirements.txt
python scripts/generate_data.py      # simulated landing files
python run_pipeline.py --report      # bronze → silver → audit → gold → data dictionary, then the readout and charts
python -m pytest -q tests            # 13 end-to-end checks
python scripts/profile_gold.py       # optional: query profiling at 1x, 5x and 10x volume
```

The tests check that:
- each planted problem is caught at the exact count planted
- the CapEx bridge ties to the cent, and the quarterly rate table reconciles to it
- the tuned GRNI query returns exactly what the original did
- GRNI is never negative
- the agent tool refuses metrics, dimensions and rows outside the catalog or the caller's role
- every gold column is documented, and the deployment templates are valid

## What's local vs. AWS
Locally Spark runs on parquet files in `lake/`. The `infra/` folder holds the AWS pieces: the Step Functions definition, a least-privilege Glue job role policy, Redshift DDL and a Glue entrypoint sketch. They are written to be deployed but are not deployed from this repo. On Glue, the publish step would be an Iceberg branch fast-forward rather than a directory move.
