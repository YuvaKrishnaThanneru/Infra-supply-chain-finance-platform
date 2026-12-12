"""Gold: business-logic tables for finance, built with SQL over published silver data and written as parquet.
Each table maps to a Redshift table in infra/redshift_ddl.sql (loaded with COPY ... FORMAT AS PARQUET)."""
from pipeline.common import LAKE, ROOT, spark


def run(s=None):
    s = s or spark()
    for t in ("purchase_orders", "receipts", "invoices", "capex_plan", "suppliers"):
        s.read.parquet(str(LAKE / "silver" / t)).createOrReplaceTempView(t)
    out = {}
    for f in sorted((ROOT / "sql/gold").glob("*.sql")):
        df = s.sql(f.read_text())
        df.write.mode("overwrite").parquet(str(LAKE / "gold" / f.stem))
        out[f.stem] = s.read.parquet(str(LAKE / "gold" / f.stem)).count()
    return {"gold_rows": out}
