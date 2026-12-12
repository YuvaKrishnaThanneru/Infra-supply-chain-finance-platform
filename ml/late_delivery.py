"""Late-delivery risk at the time a PO is placed, built on the gold delivery table.

Features use only what is known when the order is placed: the supplier's on-time rate on orders already
due before this one (no peeking at later outcomes), category, region, quantity and promised lead time.
Trained on 2025 orders and tested on 2026 orders. Compared with a baseline that uses the supplier's
historical on-time rate alone.
"""
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.compose import ColumnTransformer

ROOT = Path(__file__).resolve().parents[1]


def features():
    c = duckdb.connect()
    d = c.execute(f"""
        select d.*, p.qty, datediff('day', p.order_date, p.promised_date) as promised_lead_days
        from read_parquet('{ROOT}/lake/gold/fct_supplier_delivery/*.parquet') d
        join read_parquet('{ROOT}/lake/silver/purchase_orders/*/*.parquet') p using (po_id, po_line)""").df()
    d = d.sort_values("order_date").reset_index(drop=True)
    d["late"] = (~d.on_time).astype(int)
    # supplier on-time rate from orders whose promised date had already passed when this order was placed
    rates = []
    for sid, g in d.groupby("supplier_id"):
        g = g.sort_values("order_date")
        due = g.sort_values("promised_date")[["promised_date", "late"]]
        cum = due.late.cumsum().values; n = np.arange(1, len(due) + 1); pdts = due.promised_date.values
        k = np.searchsorted(pdts, g.order_date.values, side="left")
        prior_n = k; prior_late = np.where(k > 0, cum[np.maximum(k - 1, 0)], 0)
        rate = (prior_late + 1) / (prior_n + 5)            # smoothed toward a 20% prior while history is thin
        rates.append(pd.Series(rate, index=g.index))
    d["supplier_prior_late_rate"] = pd.concat(rates)
    d["log_qty"] = np.log1p(d.qty)
    return d


def main():
    d = features()
    train, test = d[d.order_date < pd.Timestamp("2026-01-01")], d[d.order_date >= pd.Timestamp("2026-01-01")]
    num, cat = ["supplier_prior_late_rate", "log_qty", "promised_lead_days"], ["category", "region"]
    model = make_pipeline(ColumnTransformer([("n", StandardScaler(), num), ("c", OneHotEncoder(handle_unknown="ignore"), cat)]),
                          LogisticRegression(max_iter=1000))
    model.fit(train[num + cat], train.late)
    p = model.predict_proba(test[num + cat])[:, 1]
    auc = roc_auc_score(test.late, p)
    base = roc_auc_score(test.late, test.supplier_prior_late_rate)
    top = test.assign(p=p).sort_values("p", ascending=False)
    k = int(len(top) * 0.2)
    capture = top.late.iloc[:k].sum() / top.late.sum()
    out = {"train_orders": len(train), "test_orders": len(test), "late_rate_test": float(test.late.mean()),
           "auc_model": round(float(auc), 3), "auc_supplier_rate_only": round(float(base), 3),
           "late_orders_caught_in_top_20pct": round(float(capture), 3)}
    print(out)
    return out


if __name__ == "__main__":
    main()
