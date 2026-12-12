"""Bronze: land each ERP extract as typed parquet, one partition per source month, with lineage columns.

Re-running a month (for example a re-delivered file) overwrites only that partition, so loads are idempotent.
"""
from pyspark.sql import functions as F
from pipeline.common import LAND, LAKE, SCHEMAS, spark


def load_file(s, entity, path, month):
    df = (s.read.option("header", True).schema(SCHEMAS[entity]).csv(str(path))
          .withColumn("_source_file", F.lit(path.name)).withColumn("_ingested_at", F.current_timestamp())
          .withColumn("month", F.lit(month)))
    df.write.mode("overwrite").partitionBy("month").parquet(str(LAKE / "bronze" / entity))
    return df.count()


def run(s=None, redelivery=True):
    s = s or spark()
    counts = {}
    for entity in ("purchase_orders", "receipts", "invoices"):
        for f in sorted((LAND / entity).glob("*.csv")):
            counts[(entity, f.stem)] = load_file(s, entity, f, f.stem)
    for entity, name in (("fx_rates", "fx_rates"), ("capex_plan", "capex_plan"), ("suppliers", "suppliers")):
        (s.read.option("header", True).schema(SCHEMAS[entity]).csv(str(LAND / entity / f"{name}.csv"))
         .withColumn("_ingested_at", F.current_timestamp()).write.mode("overwrite").parquet(str(LAKE / "bronze" / entity)))
    if redelivery:            # a corrected file for one month arrives later and replaces that partition
        for f in sorted((LAND / "receipts_redelivery").glob("*.csv")):
            counts[("receipts", f.stem + " (redelivered)")] = load_file(s, "receipts", f, f.stem)
    return counts
