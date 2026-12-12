"""AWS Glue job entry point: a sketch of how the local pipeline maps to Glue. Deployment template; not run from this repo.

What carries over unchanged: the PySpark transforms (silver.transform, silver.audit, the gold SQL files).
What changes on AWS:
  - Spark session comes from GlueContext, and paths are S3 prefixes instead of local folders.
  - Publish: locally a partition directory is copied from _staging to silver. On AWS the natural equivalent
    is an Apache Iceberg table with a staging branch: write to the branch, run the Glue Data Quality ruleset
    (rules/silver_rules.dqdl), then fast-forward main only for partitions that pass.
"""
import sys
from awsglue.context import GlueContext          # available inside AWS Glue
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "layer", "lake_prefix"])
spark = GlueContext(SparkContext.getOrCreate()).spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
LAKE = args["lake_prefix"]                        # e.g. s3://scf-lake-111122223333

if args["layer"] == "gold":
    import pathlib
    for t in ("purchase_orders", "receipts", "invoices", "capex_plan", "suppliers"):
        spark.read.parquet(f"{LAKE}/silver/{t}").createOrReplaceTempView(t)
    for f in sorted(pathlib.Path("sql/gold").glob("*.sql")):          # shipped with the job as --extra-files
        spark.sql(f.read_text()).write.mode("overwrite").parquet(f"{LAKE}/gold/{f.stem}")
