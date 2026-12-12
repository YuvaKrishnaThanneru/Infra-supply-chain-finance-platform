"""Simulated data-center hardware procurement data for a cloud provider's supply chain finance team.

Everything is synthetic: 8 regions, 40 suppliers, 6 hardware categories, Jan 2025 to Nov 2026.
It is not AWS or Amazon data. Files land in landing/<entity>/<YYYY-MM>.csv like monthly ERP extracts.
Planted problems (PLANTED) let every check be tested against a known answer.
"""
from pathlib import Path
import json
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LAND = ROOT / "landing"
START, END = pd.Timestamp("2025-01-01"), pd.Timestamp("2026-11-30")
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-northeast-1", "ap-southeast-2", "sa-east-1", "ap-south-1"]
CATS = {"Servers": (12000, 6), "Networking": (25000, 6), "Storage": (18000, 5), "Power": (60000, 10), "Cooling": (45000, 10), "Racks": (2500, 10)}
FX0 = {"USD": 1.0, "EUR": 1.08, "JPY": 0.0067}            # USD per unit of currency
PLANTED = {"duplicate_invoice_lines": 60, "price_variance_lines": 120, "over_receipt_lines": 25, "invoice_before_receipt_lines": 40,
           "negative_price_invoice_month": "2026-06", "negative_price_rows": 3, "fx_gap_dates": ["2026-03-10", "2026-03-11", "2026-03-12"],
           "redelivered_receipts_month": "2026-09", "price_tolerance": 0.02}


def main(seed=21):
    rng = np.random.default_rng(seed)
    for d in ("purchase_orders", "receipts", "invoices", "fx_rates", "capex_plan", "suppliers"):
        (LAND / d).mkdir(parents=True, exist_ok=True)
        for f in (LAND / d).glob("*"):
            f.unlink()

    sup = pd.DataFrame({"supplier_id": [f"SUP{i:03d}" for i in range(40)],
                        "supplier_name": [f"Supplier {i:02d}" for i in range(40)],
                        "currency": rng.choice(["USD", "EUR", "JPY"], 40, p=[.6, .25, .15]),
                        "category": rng.choice(list(CATS), 40),
                        "reliability": np.round(rng.beta(6, 2, 40), 3)})
    sup.drop(columns="reliability").to_csv(LAND / "suppliers/suppliers.csv", index=False)

    # daily FX (business days), with a three-day feed outage
    days = pd.bdate_range(START - pd.Timedelta(days=10), END)
    fx = []
    for c in ("EUR", "JPY"):
        walk = FX0[c] * np.exp(np.cumsum(rng.normal(0, 0.004, len(days))))
        fx += [(d.date(), c, round(v, 6)) for d, v in zip(days, walk)]
    fx = pd.DataFrame(fx, columns=["rate_date", "currency", "usd_per_unit"])
    fx = fx[~fx.rate_date.astype(str).isin(PLANTED["fx_gap_dates"])]
    fx.to_csv(LAND / "fx_rates/fx_rates.csv", index=False)

    # monthly CapEx plan by region x category (units and planned USD unit price)
    months = pd.period_range(START, END + pd.offsets.MonthEnd(1), freq="M")
    plan = []
    base_units = {"Servers": 900, "Networking": 160, "Storage": 360, "Power": 24, "Cooling": 32, "Racks": 480}
    for r in REGIONS:
        rs = rng.uniform(0.5, 1.6)
        for c, (p, _) in CATS.items():
            for i, m in enumerate(months):
                plan.append((str(m), r, c, int(base_units[c] * rs * (1 + 0.02 * i) * rng.uniform(0.85, 1.15)), round(p * (1 - 0.003 * i), 2)))
    plan = pd.DataFrame(plan, columns=["plan_month", "region", "category", "planned_units", "planned_unit_price_usd"])
    plan.to_csv(LAND / "capex_plan/capex_plan.csv", index=False)

    # purchase orders: actual demand tracks plan with noise; suppliers price around list with drift
    po = []
    pid = 0
    for pr in plan.itertuples():
        units = int(pr.planned_units * rng.uniform(0.75, 1.3))
        cands = sup[sup.category == pr.category]
        if cands.empty:
            cands = sup
        cand_ids, cand_cur = cands.supplier_id.values, cands.currency.values
        while units > 0:
            q = int(min(units, rng.integers(2, 40) if pr.category in ("Servers", "Racks", "Storage") else rng.integers(1, 6)))
            j = int(rng.integers(len(cand_ids)))
            s = pd.Series({"supplier_id": cand_ids[j], "currency": cand_cur[j]})
            od = pd.Period(pr.plan_month).start_time + pd.Timedelta(days=int(rng.integers(0, 28)))
            if od > END:
                break
            usd_price = CATS[pr.category][0] * rng.uniform(0.9, 1.12) * (1 + 0.004 * (od.year - 2025) * 12)
            local = usd_price / FX0[s.currency]
            lead = int(rng.integers(20, 75))
            pid += 1
            po.append((f"PO{pid // 3:06d}", pid % 3 + 1, s.supplier_id, pr.region, f"{pr.region}-dc{int(rng.integers(1, 5))}", pr.category, q,
                       round(local, 2), s.currency, od.date(), (od + pd.Timedelta(days=lead)).date()))
            units -= q
    po = pd.DataFrame(po, columns=["po_id", "po_line", "supplier_id", "region", "site", "category", "qty", "unit_price", "currency", "order_date", "promised_date"])
    po["order_date"] = pd.to_datetime(po.order_date); po["promised_date"] = pd.to_datetime(po.promised_date)

    # receipts: delivery delay depends on supplier reliability; partial receipts
    rel = po.supplier_id.map(sup.set_index("supplier_id").reliability).values
    late = rng.random(len(po)) > rel
    delay = np.where(late, rng.integers(5, 45, len(po)), rng.integers(-10, 3, len(po)))
    first_rcv = po.promised_date + pd.to_timedelta(delay, "D")
    po["was_late"] = late
    rc = []
    rid = 0
    over_idx = set(rng.choice(np.where(first_rcv <= END - pd.Timedelta(days=40))[0], PLANTED["over_receipt_lines"], replace=False))
    for i, r in enumerate(po.itertuples()):
        if first_rcv[i] > END:
            continue
        parts = 1 if r.qty < 4 else int(rng.choice([1, 2, 3], p=[.6, .3, .1]))
        splits = np.diff(np.sort(np.r_[0, rng.choice(np.arange(1, r.qty), parts - 1, replace=False) if parts > 1 else [], r.qty])).astype(int)
        t = first_rcv[i]
        for k, q in enumerate(splits):
            if t > END:
                break
            rid += 1
            q2 = q + (int(rng.integers(1, 4)) if (i in over_idx and k == len(splits) - 1) else 0)
            rc.append((f"GR{rid:07d}", r.po_id, r.po_line, t.date(), int(q2)))
            t = t + pd.Timedelta(days=int(rng.integers(3, 20)))
    rc = pd.DataFrame(rc, columns=["receipt_id", "po_id", "po_line", "received_date", "received_qty"])
    rc["received_date"] = pd.to_datetime(rc.received_date)

    # invoices: one line per receipt, 5-40 days later; planted price variances, duplicates, and invoices ahead of receipt
    pol = po.set_index(["po_id", "po_line"])
    inv = rc.merge(po[["po_id", "po_line", "supplier_id", "unit_price", "currency"]], on=["po_id", "po_line"])
    inv["invoice_date"] = inv.received_date + pd.to_timedelta(rng.integers(5, 40, len(inv)), "D")
    inv = inv[inv.invoice_date <= END].copy()
    inv = inv.sample(frac=0.93, random_state=3)          # some receipts not invoiced yet (GRNI)
    inv["billed_qty"] = inv.received_qty
    inv["billed_unit_price"] = inv.unit_price
    pv = rng.choice(inv.index, PLANTED["price_variance_lines"], replace=False)
    inv.loc[pv, "billed_unit_price"] = (inv.loc[pv, "unit_price"] * rng.uniform(1.04, 1.12, len(pv))).round(2)
    inv["invoice_id"] = [f"INV{i:07d}" for i in range(len(inv))]
    inv["invoice_line"] = 1
    # invoices billed before anything was received (on open PO lines with no receipt)
    open_lines = po[~po.set_index(["po_id", "po_line"]).index.isin(rc.set_index(["po_id", "po_line"]).index) & (po.order_date < END - pd.Timedelta(days=30))]
    early = open_lines.sample(PLANTED["invoice_before_receipt_lines"], random_state=4)
    early_inv = pd.DataFrame({"po_id": early.po_id, "po_line": early.po_line, "supplier_id": early.supplier_id, "currency": early.currency,
                              "invoice_date": (early.order_date + pd.Timedelta(days=10)).values, "billed_qty": early.qty,
                              "billed_unit_price": early.unit_price, "invoice_id": [f"INVE{i:05d}" for i in range(len(early))], "invoice_line": 1})
    inv = pd.concat([inv[["invoice_id", "invoice_line", "po_id", "po_line", "supplier_id", "invoice_date", "billed_qty", "billed_unit_price", "currency"]], early_inv[["invoice_id", "invoice_line", "po_id", "po_line", "supplier_id", "invoice_date", "billed_qty", "billed_unit_price", "currency"]]])
    dup = inv.sample(PLANTED["duplicate_invoice_lines"], random_state=5)
    dup = dup.assign(invoice_date=pd.to_datetime(dup.invoice_date) + pd.Timedelta(days=1))   # supplier re-sends the same invoice line a day later
    inv = pd.concat([inv, dup])
    inv["invoice_date"] = pd.to_datetime(inv.invoice_date)
    inv = inv[inv.invoice_date <= END]
    # a bad batch: one month's invoice file has negative prices
    bad_month = inv[inv.invoice_date.dt.strftime("%Y-%m") == PLANTED["negative_price_invoice_month"]].sample(PLANTED["negative_price_rows"], random_state=6).index
    inv.loc[bad_month, "billed_unit_price"] = -inv.loc[bad_month, "billed_unit_price"].abs()

    def write_monthly(df, entity, datecol):
        df = df.copy()
        df["_m"] = pd.to_datetime(df[datecol]).dt.strftime("%Y-%m")
        for m, g in df.groupby("_m"):
            g.drop(columns="_m").to_csv(LAND / entity / f"{m}.csv", index=False)

    write_monthly(po.drop(columns="was_late"), "purchase_orders", "order_date")
    write_monthly(rc, "receipts", "received_date")
    write_monthly(inv, "invoices", "invoice_date")
    # one receipts month is re-delivered with corrections: the pipeline must replace, not append
    m = PLANTED["redelivered_receipts_month"]
    f = LAND / "receipts" / f"{m}.csv"
    first = pd.read_csv(f)
    (LAND / "receipts" / f"{m}.csv").write_text(first.to_csv(index=False))
    corrected = first.copy()
    fix = corrected[corrected.received_qty > 1].index[:5]
    corrected.loc[fix, "received_qty"] = corrected.loc[fix, "received_qty"] - 1        # supplier corrected five receipt quantities
    PLANTED["redelivery_corrected_rows"] = len(fix)
    (ROOT / "landing/receipts_redelivery").mkdir(exist_ok=True)
    corrected.to_csv(ROOT / "landing/receipts_redelivery" / f"{m}.csv", index=False)
    po[["po_id", "po_line", "was_late"]].to_csv(ROOT / "landing/delivery_truth.csv", index=False)     # for evaluation only
    (LAND / "planted.json").write_text(json.dumps(PLANTED, indent=2))
    print({"po_lines": len(po), "receipts": len(rc), "invoice_lines": len(inv), "plan_rows": len(plan), "suppliers": len(sup)})


if __name__ == "__main__":
    main()
