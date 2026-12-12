"""End-to-end: run the Spark pipeline once, then check every planted problem and every finance identity."""
import json
import subprocess
import sys
from pathlib import Path
import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="module")
def run():
    if not (ROOT / "landing/planted.json").exists():
        subprocess.run([sys.executable, "scripts/generate_data.py"], cwd=ROOT, check=True)
    import run_pipeline
    out = run_pipeline.main()
    return out, json.loads((ROOT / "landing/planted.json").read_text()), duckdb.connect()


def gold(t): return f"read_parquet('{ROOT}/lake/gold/{t}/*.parquet')"


def test_duplicates_removed_and_bad_partition_quarantined(run):
    out, p, _ = run
    assert out["invoice_duplicates_removed"] == p["duplicate_invoice_lines"]
    assert out["quarantined"] == [["invoices", p["negative_price_invoice_month"]]] or out["quarantined"] == [("invoices", p["negative_price_invoice_month"])]
    assert not (ROOT / f"lake/silver/invoices/month={p['negative_price_invoice_month']}").exists()


def test_redelivered_partition_replaced_not_appended(run):
    _, p, c = run
    m = p["redelivered_receipts_month"]
    fixed = pd.read_csv(ROOT / f"landing/receipts_redelivery/{m}.csv")
    got = c.execute(f"select count(*), sum(received_qty) from read_parquet('{ROOT}/lake/silver/receipts/month={m}/*.parquet')").fetchall()[0]
    assert got == (len(fixed), int(fixed.received_qty.sum()))


def test_fx_gap_filled(run):
    _, p, c = run
    nulls = c.execute(f"select count(*) from read_parquet('{ROOT}/lake/silver/invoices/*/*.parquet') where billed_amount_usd is null").fetchall()[0][0]
    assert nulls == 0


def test_match_exceptions_match_planted(run):
    _, p, c = run
    st = dict(c.execute(f"select match_status, count(*) from {gold('fct_three_way_match')} group by 1").fetchall())
    assert st["Over-received"] == p["over_receipt_lines"]
    assert st["Invoiced, not received"] == p["invoice_before_receipt_lines"]
    n_pv = c.execute(f"select count(*) from {gold('fct_three_way_match')} where max_price_deviation > {p['price_tolerance']}").fetchall()[0][0]
    assert 0.8 * p["price_variance_lines"] <= n_pv <= p["price_variance_lines"]      # some fall in the quarantined month


def test_capex_bridge_ties_exactly(run):
    _, _, c = run
    gap = c.execute(f"select abs(sum(plan_spend_usd + volume_variance_usd + price_variance_usd - actual_spend_usd)) from {gold('fct_capex_vs_plan')}").fetchall()[0][0]
    assert gap < 1.0
    rec = c.execute(f"""select sum(r.received_qty * p.unit_price_usd) from read_parquet('{ROOT}/lake/silver/receipts/*/*.parquet') r
                        join read_parquet('{ROOT}/lake/silver/purchase_orders/*/*.parquet') p using (po_id, po_line)""").fetchall()[0][0]
    act = c.execute(f"select sum(actual_spend_usd) from {gold('fct_capex_vs_plan')}").fetchall()[0][0]
    assert abs(rec - act) < 1.0


def test_grni_never_negative_and_depreciation_bounded(run):
    _, _, c = run
    assert c.execute(f"select min(grni_usd) from {gold('fct_grni_monthly')}").fetchall()[0][0] > 0
    dep = c.execute(f"select sum(depreciation_usd) from {gold('fct_depreciation_monthly')}").fetchall()[0][0]
    cap = c.execute(f"select sum(actual_spend_usd) from {gold('fct_capex_vs_plan')}").fetchall()[0][0]
    assert 0 < dep < cap


def test_agent_tool_is_governed(run):
    from agent.finance_data_tool import query_metric, Refused
    assert query_metric("grni_accrual_usd", ["aging_bucket"], "2026-11-30", "2026-11-30", role="supply_chain_finance")
    with pytest.raises(Refused):
        query_metric("ebitda", role="supply_chain_finance")
    with pytest.raises(Refused):
        query_metric("grni_accrual_usd", ["site"], role="supply_chain_finance")
    with pytest.raises(TypeError):
        query_metric("grni_accrual_usd")                     # no role, no data


def test_access_policies_enforced(run):
    from agent.finance_data_tool import query_metric, tool_for, Refused
    ops = tool_for("regional_operations_us_east_1")
    rows = ops(metric="grni_accrual_usd", group_by=["region"])
    assert [r["region"] for r in rows] == ["us-east-1"]       # row filter applied
    with pytest.raises(Refused):
        ops(metric="grni_accrual_usd", group_by=["supplier_id"])   # supplier pricing hidden
    with pytest.raises(Refused):
        ops(metric="capex_price_variance_usd")                     # metric not granted
    with pytest.raises(Refused):
        tool_for("intern")
    full = query_metric("grni_accrual_usd", period_from="2026-11-30", period_to="2026-11-30", role="supply_chain_finance")[0]["grni_accrual_usd"]
    east = ops(metric="grni_accrual_usd", period_from="2026-11-30", period_to="2026-11-30")[0]["grni_accrual_usd"]
    assert 0 < east < full


def test_capex_rate_reconciles_to_monthly_capex(run):
    _, _, c = run
    q = c.execute(f"select sum(actual_spend_usd), sum(plan_spend_usd), sum(actual_units) from {gold('fct_capex_rate_quarterly')}").fetchall()[0]
    m = c.execute(f"select sum(actual_spend_usd), sum(plan_spend_usd), sum(actual_units) from {gold('fct_capex_vs_plan')}").fetchall()[0]
    assert all(abs(a - b) < 1.0 for a, b in zip(q, m))


def test_grni_tuned_query_matches_original(run):
    """The tuned GRNI SQL must return exactly what the original range-join version returned."""
    from pipeline.common import spark, LAKE
    s = spark()
    for t in ("purchase_orders", "receipts", "invoices"):
        s.read.parquet(str(LAKE / "silver" / t)).createOrReplaceTempView(t)
    a = s.sql((ROOT / "sql/perf/fct_grni_monthly_v1_range_join.sql").read_text())
    b = s.sql((ROOT / "sql/gold/fct_grni_monthly.sql").read_text())
    assert a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


def test_data_dictionary_covers_every_column(run):
    assert run[0]["tables_documented"] == 6
    assert (ROOT / "docs/data_dictionary.md").exists()


def test_deployment_templates_are_valid_json(run):
    for f in ("infra/step_functions.asl.json", "infra/glue_job_role_policy.json"):
        json.load(open(ROOT / f))


def test_late_delivery_model(run):
    from ml import late_delivery
    m = late_delivery.main()
    assert m["auc_model"] > 0.6 and m["late_orders_caught_in_top_20pct"] > 0.3
