"""
Kafka -> HDFS: append every raw event of a topic as Parquet, keeping topic/partition/offset.

No window and no watermark, so event order cannot drop data. failOnDataLoss stays on: if Kafka
no longer holds an offset the checkpoint expects, the query fails instead of skipping it.

IMPORTANT for readers: exactly-once holds only when reading the output directory ROOT with
Spark (which follows _spark_metadata). A file glob can also see files of unfinished batches.

Graceful stop: create the HDFS file given by --stop-file; the job finishes the running batch.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = "hdfs://namenode:9000/mta/stream"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap-servers", default="kafka:29092")
    ap.add_argument("--topic", default="mta-turnstile-stream")
    ap.add_argument("--output", default=f"{BASE}/raw")
    ap.add_argument("--checkpoint", default=f"{BASE}/checkpoint")
    ap.add_argument("--stop-file", default=f"{BASE}/_control/stop")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=50000)
    ap.add_argument("--trigger-seconds", type=int, default=5)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("mta-kafka-to-hdfs")
             .config("spark.hadoop.dfs.replication", "1").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    jvm = spark.sparkContext._jvm
    stop = jvm.org.apache.hadoop.fs.Path(args.stop_file)
    fs = stop.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    fs.delete(stop, False)

    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap_servers)
              .option("subscribe", args.topic)
              .option("startingOffsets", "earliest")  # only used when there is no checkpoint yet
              .option("failOnDataLoss", "true")
              .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
              .load()
              .select(F.col("key").cast("string").alias("key"),
                      F.col("value").cast("string").alias("value"),
                      "topic", "partition", "offset",
                      F.col("timestamp").alias("kafka_timestamp")))

    query = (events.writeStream.outputMode("append").format("parquet")
             .option("compression", "snappy")
             .option("path", args.output)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds")
             .start())
    print("stream started", flush=True)

    while query.isActive:
        if fs.exists(stop) and not query.status["isTriggerActive"]:
            query.stop()
            print("stopped gracefully", flush=True)
            break
        query.awaitTermination(1)  # raises if the query failed

    failed = query.exception()
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
