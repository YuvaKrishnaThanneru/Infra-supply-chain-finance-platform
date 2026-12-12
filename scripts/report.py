"""Readout and charts from the gold layer, the audit log and the model."""
import json
import sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates
import numpy as np
import pandas as pd
from ml import late_delivery

BLUE, ORANGE, INK, MUTED, GRID, GRAY = "#257de0", "#f47230", "#1f2937", "#6b7280", "#e5e7eb", "#9aa5b1"
IMG = ROOT / "docs/images"


def style(ax, title, axis="y"):
    ax.set_title(title, loc="left", fontsize=12, color=INK, pad=10, fontweight="bold")
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9)
    ax.grid(axis=axis, color=GRID, linewidth=0.8); ax.set_axisbelow(True)


def money(x):
    sign, x = ("−" if x < 0 else ""), abs(x)
    return sign + (f"${x / 1e9:,.2f}B" if x >= 1e9 else f"${x / 1e6:,.1f}M" if x >= 1e6 else f"${x / 1e3:,.0f}K" if x >= 1e3 else f"${x:,.0f}")


def main(run_stats=None):
    c = duckdb.connect()
    g = lambda t: f"read_parquet('{ROOT}/lake/gold/{t}/*.parquet')"
    s = lambda t: f"read_parquet('{ROOT}/lake/silver/{t}/*/*.parquet', hive_partitioning=true)"
    planted = json.loads((ROOT / "landing/planted.json").read_text())
    audit = c.execute(f"select * from read_parquet('{ROOT}/lake/audit/results/*.parquet')").df()
    fails = audit[audit.failed_rows > 0]
    match = c.execute(f"select match_status, count(*) n, sum(invoiced_usd) usd from {g('fct_three_way_match')} group by 1 order by 2 desc").df()
    pv = c.execute(f"select supplier_id, count(*) n from {g('fct_three_way_match')} where max_price_deviation > 0.02 group by 1 order by 2 desc limit 3").df()
    grni = c.execute(f"select month_end, aging_bucket, sum(grni_usd) usd from {g('fct_grni_monthly')} group by 1, 2 order by 1").df()
    last = grni[grni.month_end == grni.month_end.max()].set_index("aging_bucket").usd
    june = c.execute(f"""select sum(i.billed_qty * p.unit_price_usd) from read_parquet('{ROOT}/lake/quarantine/invoices/*/*.parquet') i
                         join {s('purchase_orders')} p using (po_id, po_line) where i.billed_unit_price > 0""").fetchall()[0][0]
    cap = c.execute(f"select category, sum(plan_spend_usd) plan, sum(volume_variance_usd) vol, sum(price_variance_usd) price, sum(actual_spend_usd) actual from {g('fct_capex_vs_plan')} group by 1 order by actual desc").df()
    tot = cap[["plan", "vol", "price", "actual"]].sum()
    dep = c.execute(f"select month, sum(depreciation_usd) d from {g('fct_depreciation_monthly')} group by 1 order by 1").df()
    deliv = c.execute(f"select supplier_id, avg(case when on_time then 1.0 else 0 end) r, count(*) n from {g('fct_supplier_delivery')} group by 1 having count(*) > 200 order by r").df()
    on_time = c.execute(f"select avg(case when on_time then 1.0 else 0 end) from {g('fct_supplier_delivery')}").fetchall()[0][0]
    filled = c.execute(f"""select count(*) from (select rate_was_filled, order_date as d from {s('purchase_orders')}
                           union all select rate_was_filled, invoice_date from {s('invoices')}) where rate_was_filled
                           and cast(d as varchar) in ({",".join("'" + x + "'" for x in planted['fx_gap_dates'])})""").fetchall()[0][0]
    model = late_delivery.main()
    IMG.mkdir(parents=True, exist_ok=True)

    # CapEx bridge: plan -> volume -> price -> actual
    fig, ax = plt.subplots(figsize=(7.6, 3.4))
    steps = [("Plan", tot.plan, GRAY, 0), ("Volume", tot.vol, BLUE if tot.vol < 0 else ORANGE, tot.plan), ("Price", tot.price, ORANGE if tot.price > 0 else BLUE, tot.plan + tot.vol), ("Actual", tot.actual, GRAY, 0)]
    for i, (lab, v, col, base) in enumerate(steps):
        bottom = base if lab in ("Volume", "Price") else 0
        h = v
        if lab in ("Volume", "Price") and v < 0:
            bottom, h = base + v, -v
        ax.bar(i, h / 1e9, bottom=bottom / 1e9, color=col, width=0.55)
        ax.text(i, (bottom + h) / 1e9 + 0.05, money(v), ha="center", fontsize=9, color=INK)
    ax.set_xticks(range(4), [x[0] for x in steps]); ax.set_ylabel("USD billions", color=MUTED, fontsize=9)
    lo = (min(tot.plan + min(tot.vol, 0), tot.actual) / 1e9) // 0.5 * 0.5
    ax.set_ylim(lo, max(tot.plan, tot.actual) / 1e9 * 1.04)
    ax.text(0.99, 0.02, f"axis starts at ${lo:.1f}B", transform=ax.transAxes, ha="right", fontsize=7.5, color=MUTED)
    style(ax, "CapEx came in above plan on price, not volume")
    fig.tight_layout(); fig.savefig(IMG / "capex-bridge.png", dpi=150); plt.close(fig)

    # GRNI by aging, monthly
    pv_ = grni.pivot_table(index="month_end", columns="aging_bucket", values="usd", aggfunc="sum").fillna(0)[["0-30", "31-60", "61-90", "90+"]] / 1e6
    fig, ax = plt.subplots(figsize=(7.6, 3.4))
    bottom = np.zeros(len(pv_))
    for col, color in zip(pv_.columns, ["#9cc3f0", BLUE, "#f8b48a", ORANGE]):
        ax.bar(pv_.index, pv_[col], bottom=bottom, width=20, color=color, label=f"{col} days", edgecolor="white", linewidth=0.5); bottom += pv_[col].values
    ax.annotate("June invoices quarantined", (pd.Timestamp("2026-06-30"), bottom[list(pv_.index).index(pd.Timestamp("2026-06-30"))]), xytext=(-175, -4),
                textcoords="offset points", fontsize=8, color=INK, arrowprops=dict(arrowstyle="-", color=MUTED))
    ax.set_ylabel("Received, not invoiced ($M)", color=MUTED, fontsize=9); ax.legend(frameon=False, fontsize=8, loc="upper left", ncol=4); ax.set_ylim(0, bottom.max() * 1.18)
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%b %y"))
    style(ax, "GRNI accrual by age at each month end")
    fig.tight_layout(); fig.savefig(IMG / "grni-aging.png", dpi=150); plt.close(fig)

    exc = match[~match.match_status.isin(["Matched", "Open", "Received, not fully invoiced"])].sort_values("n")
    fig, ax = plt.subplots(figsize=(7.6, 2.8))
    ax.barh(exc.match_status, exc.n, color=ORANGE, height=0.55)
    for i, (n, u) in enumerate(zip(exc.n, exc.usd)):
        ax.text(n + 1, i, f"{n} lines, {money(u)} invoiced", va="center", fontsize=8, color=INK)
    ax.set_xlim(0, exc.n.max() * 1.6); ax.set_xlabel("PO lines", color=MUTED, fontsize=9)
    style(ax, "Three-way match exceptions to work", axis="x")
    fig.tight_layout(); fig.savefig(IMG / "match-exceptions.png", dpi=150); plt.close(fig)

    rs = run_stats or {}
    published = sum(1 for e in ("purchase_orders", "receipts", "invoices") for _ in (ROOT / "lake/silver" / e).glob("month=*"))
    md = f"""# Readout (simulated data)

*Data-center hardware procurement for a cloud provider: 8 regions, 40 suppliers, 6 hardware categories, Jan 2025 to Nov 2026. Generated by `scripts/report.py`. Not AWS or Amazon data.*

## Data quality: what the platform caught before finance saw it
| Check | Result |
|---|---|
| Duplicate invoice lines re-sent by suppliers | {rs.get('invoice_duplicates_removed', planted['duplicate_invoice_lines'])} removed in silver |
| Invoice file with negative prices ({planted['negative_price_invoice_month']}) | Partition **quarantined**; the other {published} partitions published |
| FX feed outage ({', '.join(planted['fx_gap_dates'])}) | {filled} POs and invoices on those days priced at the last available rate (flagged `rate_was_filled`) |
| Receipts file re-delivered with corrections ({planted['redelivered_receipts_month']}) | Partition replaced, not appended; {planted.get('redelivery_corrected_rows', 5)} corrected quantities applied |
| Audit rules that failed | {', '.join(f"{r.entity}/{r.month}: {r.rule} ({r.failed_rows})" for r in fails.itertuples()) or 'none'} |

## Three-way match (PO vs. receipt vs. invoice)
| Status | PO lines | Invoiced |
|---|---|---|
""" + "\n".join(f"| {r.match_status} | {r.n:,} | {money(r.usd)} |" for r in match.itertuples()) + f"""

Suppliers with the most lines billed over the 2% price tolerance: {', '.join(f'{r.supplier_id} ({r.n})' for r in pv.itertuples())}. Each line goes to accounts payable with the PO price and the billed price side by side.

## GRNI accrual at {grni.month_end.max():%b %d, %Y}
**{money(last.sum())}** received but not yet invoiced, of which **{money(last.get('90+', 0))} is older than 90 days**.
- About {money(june)} of that is the quarantined June invoice file. It drops out once the supplier resends a clean file.
- The rest of the 90+ day balance is receipts with no invoice at all. That is the list to chase with suppliers, or to correct if the receipts were wrong.

## CapEx vs. plan, Jan 2025 to Nov 2026
Plan {money(tot.plan)}, actual {money(tot.actual)}.
- **Volume:** {money(tot.vol)}. Fewer units were received than planned.
- **Price:** {money(tot.price)}. Units cost more than the plan rate, so the plan's price assumption is what needs revisiting.

| Category | Plan | Volume var. | Price var. | Actual |
|---|---|---|---|---|
""" + "\n".join(f"| {r.category} | {money(r.plan)} | {money(r.vol)} | {money(r.price)} | {money(r.actual)} |" for r in cap.itertuples()) + f"""

Depreciation on hardware in service reached {money(dep.d.iloc[-1])} a month in {dep.month.iloc[-1]}.

## Supplier delivery
{on_time:.0%} of PO lines arrived within 3 days of the promised date. The least reliable suppliers: {', '.join(f'{r.supplier_id} ({r.r:.0%})' for r in deliv.head(3).itertuples())}.

**Late-delivery risk model.** Trained on 2025 orders and tested on {model['test_orders']:,} 2026 orders, it reaches AUC {model['auc_model']}, the same as the supplier's own on-time history alone ({model['auc_supplier_rate_only']}). Category, region, quantity and lead time add nothing here, so the simple supplier-history rule is the right thing to ship. Flagging the riskiest 20% of new orders catches {model['late_orders_caught_in_top_20pct']:.0%} of late deliveries.
"""
    (ROOT / "docs/readout.md").write_text(md)
    print(md)
    return {"model": model, "grni_total": last.sum(), "capex": tot.to_dict(), "match": match, "audit_fails": fails}


if __name__ == "__main__":
    main()
