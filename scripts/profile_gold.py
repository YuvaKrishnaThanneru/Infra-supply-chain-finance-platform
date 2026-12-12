"""Profile the GRNI accrual query before and after tuning, at 1x and a scaled-up volume.

For each version: the physical join strategies Spark picked, wall time (best of 3, written to a no-op sink so only
compute is timed), and a check that both versions return identical results. The scale-up pilot replicates silver
POs, receipts and invoices N times under new PO ids to see how each version grows with volume.
Writes docs/performance.md.
"""
import re
import sys
import time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pyspark.sql import functions as F
from pipeline.common import LAKE, spark

V1 = (ROOT / "sql/perf/fct_grni_monthly_v1_range_join.sql").read_text()
V2 = (ROOT / "sql/gold/fct_grni_monthly.sql").read_text()


def register(s, factor):
    for t in ("purchase_orders", "receipts", "invoices"):
        df = s.read.parquet(str(LAKE / "silver" / t))
        if factor > 1:
            df = (df.crossJoin(s.range(factor).withColumnRenamed("id", "_copy"))
                    .withColumn("po_id", F.concat_ws("-", "po_id", F.col("_copy").cast("string"))).drop("_copy"))
            path = str(LAKE / "_perf" / f"{t}_x{factor}")
            df.write.mode("overwrite").parquet(path)       # materialize so the copy step isn't part of the profiled plan
            df = s.read.parquet(path)
        df.cache().count()
        df.createOrReplaceTempView(t)


def joins(df):
    return sorted(set(re.findall(r"(\w+(?:Join|NestedLoop\w*))\b", df._jdf.queryExecution().executedPlan().toString())))


def best_of(df, n=3):
    out = []
    for _ in range(n):
        t = time.perf_counter(); df.write.mode("overwrite").format("noop").save(); out.append(time.perf_counter() - t)
    return min(out)


def main(factors=(1, 5, 10)):
    s = spark(); s.sparkContext.setLogLevel("ERROR")
    rows = []
    for k in factors:
        register(s, k)
        n_rcv = s.table("receipts").count()
        a, b = s.sql(V1), s.sql(V2)
        same = a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0
        rows.append(dict(factor=k, receipts=n_rcv, v1_s=best_of(a), v2_s=best_of(b), v1_joins=joins(a), v2_joins=joins(b), identical=same))
        print(rows[-1])
    md = ["# Query performance: GRNI accrual", "",
          "The month-end GRNI accrual was the slowest gold model. Its first version joined every month end to every receipt and every invoice "
          "on a date range (`received_date <= month_end`). Spark can't hash a range condition, so it chose a **BroadcastNestedLoopJoin**, "
          "whose work grows with months x rows.", "",
          "The tuned version rolls receipts and invoices up to one row per PO line per month, gives each line a month spine starting at its "
          "first receipt, and computes running totals with window functions. Every join is now an equi-join on `(po_id, po_line, month)`.", "",
          "Measured locally (Spark `local[2]`, best of 3 runs to a no-op sink). The scale-up run replicates the simulated POs, receipts and invoices.", "",
          "| Volume | Receipts | v1 range join | v2 spine + window | Speed-up | Same result |", "|---|---|---|---|---|---|"]
    for r in rows:
        md.append(f"| {r['factor']}x | {r['receipts']:,} | {r['v1_s']:.1f}s | {r['v2_s']:.1f}s | {r['v1_s'] / r['v2_s']:.1f}x | {'yes' if r['identical'] else 'NO'} |")
    md += ["", "Join strategies Spark chose at each volume:", ""] + [
        f"- {r['factor']}x: v1 {', '.join(r['v1_joins'])}; v2 {', '.join(r['v2_joins'])}" for r in rows] + ["",
           "In Redshift, `fct_grni_monthly` is small after aggregation, so it is copied to every node (`diststyle all`) and sorted on "
           "`month_end`, so month-end filters skip blocks (see `infra/redshift_ddl.sql`)."]
    (ROOT / "docs/performance.md").write_text("\n".join(md) + "\n")
    return rows


if __name__ == "__main__":
    main()
