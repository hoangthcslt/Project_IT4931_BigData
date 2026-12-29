"""
Statistics, run-to-run comparison and compaction of the cleaned turnstile Parquet.

  stats   --input A                  row count, totals, monthly entries, schema, files
  diff    --input A --other B        exact multiset comparison of two datasets
  compact --input A --output C       rewrite partitioned by year_month only (Snappy)
"""

import argparse
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/project")
from src.storage.hdfs_util import tree_stats  # noqa: E402


def read(spark, uri):
    """Read a curated dataset with stable column order and types (partition columns are inferred)."""
    df = spark.read.parquet(uri)
    df = df.withColumn("station_id", F.col("station_id").cast("string"))
    df = df.withColumn("year_month", F.col("year_month").cast("string"))
    return df.select(sorted(df.columns))


def stats(spark, uri):
    df = read(spark, uri)
    monthly = (df.groupBy("year_month")
               .agg(F.count("*").alias("rows"), F.sum("delta_entries").alias("entries"),
                    F.sum("delta_exits").alias("exits"))
               .orderBy("year_month").collect())
    files, size = tree_stats(spark, uri)
    return {
        "path": uri,
        "rows": sum(r["rows"] for r in monthly),
        "entries": sum(r["entries"] for r in monthly),
        "exits": sum(r["exits"] for r in monthly),
        "monthly": {r["year_month"]: {"rows": r["rows"], "entries": r["entries"], "exits": r["exits"]}
                    for r in monthly},
        "parquet_files": files,
        "parquet_bytes": size,
        "avg_file_bytes": round(size / files) if files else 0,
        "schema": [f"{f.name}: {f.dataType.simpleString()}" for f in df.schema.fields],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["stats", "diff", "compact"])
    ap.add_argument("--input", required=True)
    ap.add_argument("--other")
    ap.add_argument("--output")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"mta-curated-{args.action}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ok = True

    if args.action == "stats":
        result = stats(spark, args.input)
    elif args.action == "diff":
        a, b = read(spark, args.input), read(spark, args.other)
        only_a, only_b = a.exceptAll(b).count(), b.exceptAll(a).count()
        result = {"a": args.input, "b": args.other, "rows_only_in_a": only_a, "rows_only_in_b": only_b,
                  "identical": only_a == 0 and only_b == 0}
    else:
        src = read(spark, args.input)
        (src.repartition("year_month")
         .sortWithinPartitions("year_month", "station_id", "ca", "unit", "scp", "event_timestamp")
         .write.mode("overwrite").option("compression", "snappy")
         .partitionBy("year_month").parquet(args.output))
        out = read(spark, args.output)
        only_a, only_b = src.exceptAll(out).count(), out.exceptAll(src).count()
        before, after = stats(spark, args.input), stats(spark, args.output)
        ok = only_a == 0 and only_b == 0
        result = {
            "content_identical": ok,
            "before": {k: before[k] for k in ("path", "rows", "parquet_files", "parquet_bytes", "avg_file_bytes")},
            "after": {k: after[k] for k in ("path", "rows", "parquet_files", "parquet_bytes", "avg_file_bytes")},
        }

    print(json.dumps(result, indent=2))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
