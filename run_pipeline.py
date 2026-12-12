"""Run the platform locally end to end: bronze -> silver (write-audit-publish) -> gold -> data dictionary."""
import json
import shutil
import sys
from pipeline.common import LAKE, spark
from pipeline import bronze, silver, gold


def main():
    if LAKE.exists():
        shutil.rmtree(LAKE)
    s = spark()
    s.sparkContext.setLogLevel("ERROR")
    b = bronze.run(s)
    sv = silver.run(s)
    g = gold.run(s)
    sys.path.insert(0, "scripts")
    import data_dictionary
    out = {"bronze_files": len(b), **sv, **g, "tables_documented": data_dictionary.build()}
    print(json.dumps(out, indent=2, default=str))
    if "--report" in sys.argv:
        import report
        report.main(out)
    return out


if __name__ == "__main__":
    main()
