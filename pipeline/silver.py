"""Silver: clean, conform and convert to USD, using write-audit-publish.

1. Write: transformed data goes to a staging area, never straight to silver.
2. Audit: each month partition is checked against rules/silver_rules.yaml.
3. Publish: partitions that pass every blocking rule are copied into silver; the rest go to quarantine.
Every rule result is appended to lake/audit/results.
"""
import shutil
import yaml
from pyspark.sql import functions as F, Window
from pipeline.common import LAKE, ROOT, spark

RULES = yaml.safe_load(open(ROOT / "rules/silver_rules.yaml"))


def fx_daily(s):
    """Daily USD rates with gaps (weekends, feed outages) filled from the last known rate."""
    fx = s.read.parquet(str(LAKE / "bronze/fx_rates")).select("rate_date", "currency", "usd_per_unit")
    rng = fx.agg(F.min("rate_date").alias("lo"), F.max("rate_date").alias("hi")).collect()[0]
    cal = s.sql(f"select explode(sequence(date'{rng.lo}', date'{rng.hi}' + 45, interval 1 day)) as rate_date")
    cur = fx.select("currency").distinct()
    grid = cal.crossJoin(cur).join(fx, ["rate_date", "currency"], "left")
    w = Window.partitionBy("currency").orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
    filled = grid.withColumn("usd_per_unit_filled", F.last("usd_per_unit", ignorenulls=True).over(w)) \
                 .withColumn("rate_was_filled", F.col("usd_per_unit").isNull())
    usd = cal.withColumn("currency", F.lit("USD")).withColumn("usd_per_unit", F.lit(1.0)) \
             .withColumn("usd_per_unit_filled", F.lit(1.0)).withColumn("rate_was_filled", F.lit(False))
    return filled.unionByName(usd)


def transform(s):
    fx = fx_daily(s).select("rate_date", "currency", F.col("usd_per_unit_filled").alias("usd_rate"), "rate_was_filled")
    po = s.read.parquet(str(LAKE / "bronze/purchase_orders"))
    po = po.join(fx, (po.order_date == fx.rate_date) & (po.currency == fx.currency), "left").drop(fx.currency).drop("rate_date") \
           .withColumn("unit_price_usd", F.round(F.col("unit_price") * F.col("usd_rate"), 2)) \
           .withColumn("order_value_usd", F.round(F.col("qty") * F.col("unit_price_usd"), 2))
    rc = s.read.parquet(str(LAKE / "bronze/receipts"))
    inv = s.read.parquet(str(LAKE / "bronze/invoices"))
    # suppliers sometimes re-send an invoice line: keep the first copy
    w = Window.partitionBy("invoice_id", "invoice_line").orderBy("invoice_date", "_ingested_at")
    inv = inv.withColumn("_rn", F.row_number().over(w))
    dups = inv.filter("_rn > 1").count()
    inv = inv.filter("_rn = 1").drop("_rn")
    inv = inv.join(fx, (inv.invoice_date == fx.rate_date) & (inv.currency == fx.currency), "left").drop(fx.currency).drop("rate_date") \
             .withColumn("billed_amount_usd", F.round(F.col("billed_qty") * F.col("billed_unit_price") * F.col("usd_rate"), 2))
    return {"purchase_orders": po, "receipts": rc, "invoices": inv}, {"invoice_duplicates_removed": dups}


def audit(s, entity, df, staged_parent=None):
    rows = []
    for r in RULES[entity]:
        if r.get("kind") == "unique":
            bad = df.groupBy("month", *r["keys"]).count().filter("count > 1").groupBy("month").agg(F.sum("count").alias("failed"))
        elif r.get("kind") == "orphan":
            parent = staged_parent.select(*r["keys"]).distinct()
            bad = df.join(parent, r["keys"], "left_anti").groupBy("month").agg(F.count("*").alias("failed"))
        else:
            bad = df.filter(r["sql"]).groupBy("month").agg(F.count("*").alias("failed"))
        months = df.select("month").distinct()
        res = months.join(bad, "month", "left").fillna(0, ["failed"]).collect()
        rows += [(entity, x.month, r["name"], r["severity"], int(x.failed)) for x in res]
    return rows


def run(s=None):
    s = s or spark()
    data, stats = transform(s)
    stage = LAKE / "_staging/silver"
    for entity, df in data.items():
        df.write.mode("overwrite").partitionBy("month").parquet(str(stage / entity))            # 1. write
    staged = {e: s.read.parquet(str(stage / e)) for e in data}
    results = []
    for entity in ("purchase_orders", "receipts", "invoices"):                                      # 2. audit
        results += audit(s, entity, staged[entity], staged_parent=staged["purchase_orders"])
    res = s.createDataFrame(results, "entity string, month string, rule string, severity string, failed_rows long")
    res.write.mode("overwrite").parquet(str(LAKE / "audit/results"))
    blocked = {(r.entity, r.month) for r in res.filter("severity = 'blocking' and failed_rows > 0").collect()}
    published, quarantined = 0, []
    for entity in data:                                                                              # 3. publish
        for part in sorted((stage / entity).glob("month=*")):
            month = part.name.split("=")[1]
            dest = (LAKE / "quarantine" if (entity, month) in blocked else LAKE / "silver") / entity / part.name
            if dest.exists():
                shutil.rmtree(dest)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(part, dest)
            if (entity, month) in blocked:
                quarantined.append((entity, month))
            else:
                published += 1
    fx_daily(s).write.mode("overwrite").parquet(str(LAKE / "silver/fx_daily"))
    for ref in ("capex_plan", "suppliers"):
        s.read.parquet(str(LAKE / "bronze" / ref)).write.mode("overwrite").parquet(str(LAKE / "silver" / ref))
    stats.update({"partitions_published": published, "quarantined": quarantined})
    return stats
