"""
Copy the raw weekly turnstile files to HDFS /mta/raw/ and verify them. Safe to rerun:
a file whose size already matches is skipped, anything else is overwritten.
Exit code 1 if file count or any byte size differs from the local originals.
"""

import argparse
import glob
import json
import os
import sys

from pyspark.sql import SparkSession


def diff_sizes(local, remote):
    """Names that are missing, unexpected or of a different size. Both arguments: {name: bytes}."""
    return {
        "missing": sorted(set(local) - set(remote)),
        "unexpected": sorted(set(remote) - set(local)),
        "size_mismatch": sorted(n for n in set(local) & set(remote) if local[n] != remote[n]),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="/opt/project/data/archive/TurnstileData")
    ap.add_argument("--target", default="hdfs://namenode:9000/mta/raw")
    ap.add_argument("--expected-files", type=int, default=27)
    args = ap.parse_args()

    spark = SparkSession.builder.appName("mta-load-raw").getOrCreate()
    jvm = spark.sparkContext._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    fs = Path(args.target).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    fs.mkdirs(Path(args.target))

    local = {os.path.basename(p): os.path.getsize(p)
             for p in glob.glob(os.path.join(args.source, "turnstile_*.txt"))}

    def remote_sizes():
        return {s.getPath().getName(): s.getLen() for s in fs.listStatus(Path(args.target))}

    before = remote_sizes()
    copied, skipped = 0, 0
    for name in sorted(local):
        if before.get(name) == local[name]:
            skipped += 1
            continue
        fs.copyFromLocalFile(False, True, Path("file://" + os.path.join(args.source, name)),
                             Path(f"{args.target}/{name}"))
        copied += 1

    remote = remote_sizes()
    diff = diff_sizes(local, remote)
    ok = len(local) == args.expected_files and not any(diff.values())
    print(json.dumps({
        "copied": copied, "skipped_already_identical_size": skipped,
        "local_files": len(local), "local_bytes": sum(local.values()),
        "hdfs_files": len(remote), "hdfs_bytes": sum(remote.values()),
        **diff, "ok": ok,
    }, indent=2))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
