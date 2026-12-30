"""
Run the Spark SQL queries on the HDFS tables.

  run_query.py all --csv-dir /tmp/work/task3/results
  run_query.py 2 --show-sql
"""

import argparse
import csv
import os
import sys
import time

from pyspark.sql import SparkSession

sys.path.insert(0, "/opt/project")
from src.query.sql_util import execute_file, query_files, statements  # noqa: E402

REFERENCE_SOURCE = "/opt/project/data/archive/NYC_TransitPerformance/MTA_Performance_NYCT.csv"
REFERENCE_DIR = "hdfs://namenode:9000/mta/reference"
REFERENCES = [(REFERENCE_SOURCE, "nyct_performance"),
              ("/opt/project/data/archive/MTA_StationLocations.csv", "stations")]


def load_reference(spark):
    """Copy the reference CSV files (unchanged) to HDFS unless they are already there."""
    jvm = spark.sparkContext._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    for source, folder in REFERENCES:
        target = Path(f"{REFERENCE_DIR}/{folder}/{os.path.basename(source)}")
        fs = target.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if not fs.exists(target) or fs.getFileStatus(target).getLen() != os.path.getsize(source):
            fs.mkdirs(target.getParent())
            fs.copyFromLocalFile(False, True, Path("file://" + source), target)


def open_session(app_name):
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")  # the timestamps are naive New York wall time
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    load_reference(spark)
    execute_file(spark, "tables.sql")
    execute_file(spark, "views.sql")
    return spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("query", choices=sorted(query_files()) + ["all"])
    ap.add_argument("--show-sql", action="store_true")
    ap.add_argument("--csv-dir")
    args = ap.parse_args()

    started = time.time()
    spark = open_session(f"mta-query-{args.query}")
    print(f"tables ready after {time.time() - started:.1f}s")

    files = query_files()
    for number in sorted(files) if args.query == "all" else [args.query]:
        name = files[number]
        sql = statements(name)[0]
        print(f"\n===== {name} =====")
        if args.show_sql:
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), name), encoding="utf-8") as f:
                print(f.read())
        t0 = time.time()
        df = spark.sql(sql)
        rows = df.collect()
        seconds = time.time() - t0
        spark.createDataFrame(rows, df.schema).show(100, truncate=False)
        print(f"{len(rows)} rows, query time {seconds:.1f}s")
        if args.csv_dir:
            os.makedirs(args.csv_dir, exist_ok=True)
            with open(os.path.join(args.csv_dir, name.replace(".sql", ".csv")), "w",
                      encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(df.columns)
                writer.writerows(rows)
    spark.stop()


if __name__ == "__main__":
    main()
