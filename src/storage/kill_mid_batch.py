"""
Test helper: SIGKILL the stream_to_hdfs driver while a micro-batch is running.

"Running" means: the batch is planned (offsets/N exists), not committed (commits/N missing) and,
so that a half-finished output file exists, a new part file already appeared in the output.
Run it inside the Spark container that hosts the driver, before or after the job starts.
"""

import json
import os
import signal
import sys
import time

sys.path.insert(0, "/opt/project")
from src.storage.hdfs_util import batch_ids, checkpoint_state, part_files  # noqa: E402

CHECKPOINT = "/mta/stream/checkpoint"
OUTPUT = "/mta/stream/raw"
TOPIC = "mta-turnstile-stream"


def driver_pids(marker="stream_to_hdfs.py"):
    pids = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                if marker.encode() in f.read() and int(pid) != os.getpid():
                    pids.append(int(pid))
        except OSError:
            pass
    return pids


def main(after_batches=1, timeout=240):
    first = (batch_ids(f"{CHECKPOINT}/commits") or [-1])[-1]
    files_at_last_commit, last_commit = len(part_files(OUTPUT)), first
    deadline = time.time() + timeout
    while time.time() < deadline:
        committed = (batch_ids(f"{CHECKPOINT}/commits") or [-1])[-1]
        if committed != last_commit:
            last_commit, files_at_last_commit = committed, len(part_files(OUTPUT))
        planned = (batch_ids(f"{CHECKPOINT}/offsets") or [-1])[-1]
        running = planned > committed and committed >= first + after_batches
        if running and len(part_files(OUTPUT)) > files_at_last_commit:
            pids = driver_pids()
            for pid in pids:
                os.kill(pid, signal.SIGKILL)
            time.sleep(3)
            state = checkpoint_state(CHECKPOINT, TOPIC)
            state.update(killed_pids=len(pids), batch_running_when_killed=planned,
                         survivors=len(driver_pids()))
            mid = (state["last_planned_batch"] or -1) > (state["last_committed_batch"] or -1)
            state["killed_mid_batch"] = bool(pids) and mid
            print(json.dumps(state, indent=2))
            sys.exit(0 if state["killed_mid_batch"] else 1)
        time.sleep(0.02)
    print(json.dumps({"killed_mid_batch": False, "reason": "timeout"}))
    sys.exit(1)


if __name__ == "__main__":
    main(*(int(a) for a in sys.argv[1:]))
