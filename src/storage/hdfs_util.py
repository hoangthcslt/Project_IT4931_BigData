"""Small HDFS helpers: WebHDFS (no JVM, fast polling) and checkpoint parsing."""

import json
import urllib.error
import urllib.request

WEBHDFS = "http://namenode:9870/webhdfs/v1"
NAMENODE = "hdfs://namenode:9000"


def list_status(path):
    """FileStatus entries of a directory, or [] if it does not exist."""
    try:
        with urllib.request.urlopen(f"{WEBHDFS}{path}?op=LISTSTATUS", timeout=10) as resp:
            return json.load(resp)["FileStatuses"]["FileStatus"]
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return []
        raise


def read_text(path):
    with urllib.request.urlopen(f"{WEBHDFS}{path}?op=OPEN&user.name=spark", timeout=10) as resp:
        return resp.read().decode("utf-8")


def batch_ids(path):
    """Numeric batch files in a checkpoint sub-directory (offsets/ or commits/)."""
    return sorted(int(s["pathSuffix"]) for s in list_status(path) if s["pathSuffix"].isdigit())


def parse_offset_log(text, topic, partition="0"):
    """End offset recorded in a Structured Streaming offsets/N file."""
    last = text.strip().splitlines()[-1]
    return json.loads(last)[topic][partition]


def checkpoint_state(checkpoint, topic):
    """What the checkpoint says: last planned batch, last committed batch and their end offsets."""
    planned = batch_ids(f"{checkpoint}/offsets")
    committed = batch_ids(f"{checkpoint}/commits")

    def end_of(batch):
        return parse_offset_log(read_text(f"{checkpoint}/offsets/{batch}"), topic)

    return {
        "last_planned_batch": planned[-1] if planned else None,
        "last_committed_batch": committed[-1] if committed else None,
        "planned_end_offset": end_of(planned[-1]) if planned else None,
        "committed_end_offset": end_of(committed[-1]) if committed else None,
    }


def part_files(path):
    return [s["pathSuffix"] for s in list_status(path) if s["pathSuffix"].startswith("part-")]


def tree_stats(spark, uri, suffix=".parquet"):
    """(number of data files, total bytes) under an HDFS directory, recursively."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    files = fs.listFiles(path, True)
    count = size = 0
    while files.hasNext():
        status = files.next()
        if status.getPath().getName().endswith(suffix):
            count += 1
            size += status.getLen()
    return count, size
