"""
Same result with and without a year_month filter: EXPLAIN plans, files and bytes read.
March 2016 by midpoint day needs the partitions 2016-03 and 2016-04.
"""

import json
import sys
import urllib.request

sys.path.insert(0, "/opt/project")
from src.query.run_query import open_session  # noqa: E402

BASE = """SELECT count(*) AS intervals, sum(delta_entries) AS entries
FROM turnstile_day
WHERE service_date BETWEEN DATE '2016-03-01' AND DATE '2016-03-31'"""
CASES = [("without year_month filter", BASE),
         ("with year_month filter", BASE + " AND year_month IN ('2016-03', '2016-04')")]


def stage_input_bytes(spark, group):
    """Bytes actually read by the tasks of one job group, from the Spark UI REST API."""
    tracker = spark.sparkContext.statusTracker()
    stages = {s for job in tracker.getJobIdsForGroup(group) for s in tracker.getJobInfo(job).stageIds}
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return sum(s["inputBytes"] for s in json.load(resp) if s["stageId"] in stages)


def main():
    spark = open_session("mta-explain-pruning")
    spark.conf.set("spark.sql.adaptive.enabled", "false")  # keeps the scan metrics on one plan
    summary = []
    for label, sql in CASES:
        print(f"\n===== {label} =====\n{sql}\n")
        df = spark.sql(sql)
        df.explain("formatted")
        group = label.replace(" ", "-")
        spark.sparkContext.setJobGroup(group, label)
        row = df.collect()[0]
        leaves = df._jdf.queryExecution().executedPlan().collectLeaves()
        metrics = leaves.apply(0).metrics()
        value = lambda key: metrics.apply(key).value()
        import time
        time.sleep(2)  # the UI listener updates asynchronously
        summary.append({"case": label, "intervals": row["intervals"], "entries": row["entries"],
                        "partitions_read": value("numPartitions"), "files_read": value("numFiles"),
                        "size_of_files_read": value("filesSize"),
                        "bytes_read_by_tasks": stage_input_bytes(spark, group)})
    print("SUMMARY " + json.dumps(summary, indent=2))
    spark.stop()
    same = summary[0]["entries"] == summary[1]["entries"] and summary[0]["intervals"] == summary[1]["intervals"]
    sys.exit(0 if same else 1)


if __name__ == "__main__":
    main()
