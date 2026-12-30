"""
Check that every (topic, partition, offset) available in Kafka is in the HDFS output exactly once.
event_id is deliberately not used: earlier smoke tests published the same events again.
Exit code 1 on any missing, extra or duplicated offset.
"""

import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/project")
from src.storage.hdfs_util import NAMENODE, part_files, tree_stats  # noqa: E402

TOPIC = "mta-turnstile-stream"
OUTPUT = "/mta/stream/raw"
KEY = ["topic", "partition", "offset"]


def main():
    spark = SparkSession.builder.appName("mta-verify-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Read the directory ROOT so that Spark follows _spark_metadata.
    out = spark.read.parquet(NAMENODE + OUTPUT).cache()
    kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
             .option("subscribe", TOPIC).option("startingOffsets", "earliest")
             .option("endingOffsets", "latest").load()
             .select(*KEY, F.col("value").cast("string").alias("value")).cache())

    rows = out.count()
    distinct = out.select(*KEY).distinct().count()
    bounds = kafka.agg(F.min("offset"), F.max("offset"), F.count("*")).first()
    missing = kafka.join(out, KEY, "left_anti").count()
    # Kafka deletes old segments (7 days by default). HDFS rows older than the first offset that
    # Kafka still has cannot be checked against it and are reported separately.
    firsts = kafka.groupBy("topic", "partition").agg(F.min("offset").alias("first_offset"))
    in_range = out.join(firsts, ["topic", "partition"]).filter(F.col("offset") >= F.col("first_offset"))
    older = rows - in_range.count()
    extra = in_range.join(kafka, KEY, "left_anti").count()
    changed = out.alias("o").join(kafka.alias("k"), KEY).filter(F.col("o.value") != F.col("k.value")).count()

    # A cached DataFrame reports no input files, so list them from a fresh read.
    committed_files = len(spark.read.parquet(NAMENODE + OUTPUT).inputFiles())
    on_disk = len(part_files(OUTPUT))
    # Diagnostic only, to show why a file glob must never be used to read this directory.
    glob_rows = spark.read.parquet(NAMENODE + OUTPUT + "/part-*.parquet").count() if on_disk == committed_files else None
    glob_error = None
    if glob_rows is None:
        try:
            glob_rows = spark.read.parquet(NAMENODE + OUTPUT + "/part-*.parquet").count()
        except Exception as exc:  # a killed writer can leave an unreadable file behind
            cause = getattr(exc, "java_exception", None)
            text = cause.toString() if cause else str(exc)
            found = [ln.strip() for ln in text.splitlines() if "not a Parquet file" in ln]
            glob_error = (found or text.splitlines())[0][:250]

    ok = missing == 0 and extra == 0 and changed == 0 and rows == distinct
    print(json.dumps({
        "kafka_offsets_available": bounds[2], "kafka_first_offset": bounds[0], "kafka_last_offset": bounds[1],
        "hdfs_rows_via_metadata": rows, "distinct_topic_partition_offset": distinct,
        "duplicated": rows - distinct, "older_than_kafka_retention": older, "missing_from_hdfs": missing, "not_in_kafka": extra,
        "value_differs": changed, "exactly_once": ok,
        "files_committed_in_spark_metadata": committed_files, "part_files_on_disk": on_disk,
        "orphan_files": on_disk - committed_files,
        "rows_if_read_with_glob": glob_rows, "glob_read_error": glob_error,
        "parquet_bytes_on_disk": tree_stats(spark, NAMENODE + OUTPUT)[1],
        "schema": [f"{f.name}: {f.dataType.simpleString()}" for f in out.schema.fields],
    }, indent=2))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
