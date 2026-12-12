from pathlib import Path
from pyspark.sql import SparkSession, types as T

ROOT = Path(__file__).resolve().parents[1]
LAND, LAKE = ROOT / "landing", ROOT / "lake"


def spark():
    """Local Spark session. In AWS Glue the job gets its session from GlueContext instead; the transforms are the same."""
    return (SparkSession.builder.master("local[2]").appName("scf-platform")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic").config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


SCHEMAS = {
    "purchase_orders": T.StructType([T.StructField("po_id", T.StringType()), T.StructField("po_line", T.IntegerType()), T.StructField("supplier_id", T.StringType()),
                                     T.StructField("region", T.StringType()), T.StructField("site", T.StringType()), T.StructField("category", T.StringType()),
                                     T.StructField("qty", T.IntegerType()), T.StructField("unit_price", T.DoubleType()), T.StructField("currency", T.StringType()),
                                     T.StructField("order_date", T.DateType()), T.StructField("promised_date", T.DateType())]),
    "receipts": T.StructType([T.StructField("receipt_id", T.StringType()), T.StructField("po_id", T.StringType()), T.StructField("po_line", T.IntegerType()),
                              T.StructField("received_date", T.DateType()), T.StructField("received_qty", T.IntegerType())]),
    "invoices": T.StructType([T.StructField("invoice_id", T.StringType()), T.StructField("invoice_line", T.IntegerType()), T.StructField("po_id", T.StringType()),
                              T.StructField("po_line", T.IntegerType()), T.StructField("supplier_id", T.StringType()), T.StructField("invoice_date", T.DateType()),
                              T.StructField("billed_qty", T.IntegerType()), T.StructField("billed_unit_price", T.DoubleType()), T.StructField("currency", T.StringType())]),
    "fx_rates": T.StructType([T.StructField("rate_date", T.DateType()), T.StructField("currency", T.StringType()), T.StructField("usd_per_unit", T.DoubleType())]),
    "capex_plan": T.StructType([T.StructField("plan_month", T.StringType()), T.StructField("region", T.StringType()), T.StructField("category", T.StringType()),
                                T.StructField("planned_units", T.IntegerType()), T.StructField("planned_unit_price_usd", T.DoubleType())]),
    "suppliers": T.StructType([T.StructField("supplier_id", T.StringType()), T.StructField("supplier_name", T.StringType()),
                               T.StructField("currency", T.StringType()), T.StructField("category", T.StringType())]),
}
