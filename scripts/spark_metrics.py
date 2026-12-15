"""List archived classic Spark sessions or summarize one session without starting compute."""

import argparse
import gzip
import json
import re
from collections import defaultdict
from statistics import median

from databricks.sdk import WorkspaceClient

CLUSTER = "1214-195617-uqw9z7yo"
PROFILE = "tick-data-lakehouse"
OPERATORS = re.compile(
    r"RangeJoin|BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|"
    r"CartesianProduct|AQEShuffleRead|AdaptiveSparkPlan|PointBinId|isFinalPlan=true",
    re.I,
)


def summarize(events):
    """Keep stage attempts separate. Count each task attempt once, including retries."""
    tasks = defaultdict(dict)
    completed = {}
    jobs = {}
    plans = {}
    app = {}
    for event in events:
        kind = event["Event"].split(".")[-1]
        if kind == "SparkListenerApplicationStart":
            app.update(id=event.get("App ID"), start_ms=event.get("Timestamp"))
        elif kind == "SparkListenerApplicationEnd":
            app["end_ms"] = event.get("Timestamp")
        elif kind == "SparkListenerJobStart":
            props = event.get("Properties") or {}
            jobs[event["Job ID"]] = {
                "start_ms": event["Submission Time"],
                "stages": event["Stage IDs"],
                "sql_id": props.get("spark.sql.execution.id"),
                "notebook_id": props.get("spark.databricks.notebook.id"),
            }
        elif kind in (
            "SparkListenerSQLExecutionStart",
            "SparkListenerSQLAdaptiveExecutionUpdate",
        ):
            plan = event.get("physicalPlanDescription") or ""
            label = "initial" if kind.endswith("Start") else "latest_adaptive"
            plans.setdefault(event["executionId"], {})[label] = sorted(
                set(OPERATORS.findall(plan))
            )
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            completed[info["Stage ID"], info["Stage Attempt ID"]] = info
        elif kind == "SparkListenerTaskEnd":
            task = event["Task Info"]
            metrics = event.get("Task Metrics") or {}
            read = metrics.get("Shuffle Read Metrics") or {}
            remote, local = read.get("Remote Bytes Read"), read.get("Local Bytes Read")
            key = event["Stage ID"], event["Stage Attempt ID"]
            tasks[key][task["Task ID"]] = {
                "duration_ms": task["Finish Time"] - task["Launch Time"],
                "partition": task.get("Index"),
                "successful": (event.get("Task End Reason") or {}).get("Reason")
                == "Success",
                "executor_ms": metrics.get("Executor Run Time"),
                "executor_cpu_ns": metrics.get("Executor CPU Time"),
                "input_bytes": (metrics.get("Input Metrics") or {}).get("Bytes Read"),
                "output_bytes": (metrics.get("Output Metrics") or {}).get(
                    "Bytes Written"
                ),
                "shuffle_read_bytes": remote + local
                if None not in (remote, local)
                else None,
                "shuffle_remote_bytes": remote,
                "shuffle_write_bytes": (metrics.get("Shuffle Write Metrics") or {}).get(
                    "Shuffle Bytes Written"
                ),
                "memory_spill_bytes": metrics.get("Memory Bytes Spilled"),
                "disk_spill_bytes": metrics.get("Disk Bytes Spilled"),
            }

    stages = []
    for key in sorted(tasks.keys() | completed.keys()):
        info = completed.get(key, {})
        rows = list(tasks[key].values())
        durations = [row["duration_ms"] for row in rows]
        successful = {
            r["partition"]
            for r in rows
            if r["successful"] and r["partition"] is not None
        }
        stage = {
            "stage": key[0],
            "attempt": key[1],
            "start_ms": info.get("Submission Time"),
            "end_ms": info.get("Completion Time"),
            "expected_tasks": info.get("Number of Tasks"),
            "observed_attempts": len(rows),
            "successful_partitions": len(successful),
            "reconciled": bool(info)
            and not info.get("Failure Reason")
            and info.get("Number of Tasks") == len(successful),
        }
        if durations:
            stage.update(
                min_ms=min(durations),
                median_ms=median(durations),
                max_ms=max(durations),
            )
            for name in rows[0]:
                if name in ("partition", "successful"):
                    continue
                values = [row[name] for row in rows]
                stage[name] = None if None in values else sum(values)
        stages.append(stage)
    return {"application": app, "jobs": jobs, "plan_markers": plans, "stages": stages}


def sessions(files, folder):
    for item in files.list_directory_contents(folder):
        if item.is_directory:
            yield from sessions(files, item.path)
        elif item.name.startswith("eventlog") and not item.name.endswith(".crc"):
            yield item


def read_events(files, parts):
    for part in parts:
        with files.download(part.path).contents as raw:
            stream = (
                gzip.GzipFile(fileobj=raw, mode="rb")
                if part.name.endswith(".gz")
                else raw
            )
            # SDK downloads yield byte chunks. A JSON line can span multiple chunks.
            tail = b""
            while chunk := stream.read(1024 * 1024):
                *lines, tail = (tail + chunk).split(b"\n")
                for line in lines:
                    if line.strip():
                        yield json.loads(line)
            if tail.strip():
                yield json.loads(tail)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "session", nargs="?", help="Relative session directory from the listing"
    )
    args = parser.parse_args()
    client = WorkspaceClient(profile=PROFILE)
    conf = client.clusters.get(CLUSTER).cluster_log_conf
    if not conf or not conf.volumes:
        parser.error("No volume configured for cluster logs.")
    root = f"{conf.volumes.destination.rstrip('/')}/{CLUSTER}/eventlog"
    groups = defaultdict(list)
    for item in sessions(client.files, root):
        groups[item.path.rsplit("/", 1)[0][len(root) :].strip("/") or "."].append(item)
    if not args.session:
        for name, parts in sorted(groups.items()):
            print(
                name, len(parts), "files", sum(p.file_size or 0 for p in parts), "bytes"
            )
        if not groups:
            parser.error("No delivered event logs yet.")
        return
    if args.session not in groups:
        parser.error("Session not found. List available sessions first.")
    # The current file can have an earlier upload timestamp than a rotated archive.
    parts = sorted(groups[args.session], key=lambda p: (p.name == "eventlog", p.name))
    report = summarize(read_events(client.files, parts))
    if not report["stages"]:
        parser.error("No stage evidence found. Check log delivery and Spark UI.")
    report.update(cluster=CLUSTER, session=args.session, files=len(parts))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
