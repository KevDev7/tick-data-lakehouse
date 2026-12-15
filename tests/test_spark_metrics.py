"""Synthetic Spark listener events, no workspace or compute required."""

import gzip
import io
import json
import unittest
from types import SimpleNamespace

from scripts.spark_metrics import read_events, summarize


def task(index, duration, attempt=0):
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": 2,
        "Stage Attempt ID": attempt,
        "Task Info": {
            "Task ID": index,
            "Index": index,
            "Launch Time": 10,
            "Finish Time": 10 + duration,
        },
        "Task End Reason": {"Reason": "Success"},
        "Task Metrics": {
            "Shuffle Read Metrics": {"Remote Bytes Read": 7, "Local Bytes Read": 4},
            "Disk Bytes Spilled": 0,
        },
    }


class EventTests(unittest.TestCase):
    def test_stage_attempts(self):
        end = {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {"Stage ID": 2, "Stage Attempt ID": 1, "Number of Tasks": 2},
        }
        earlier, latest = summarize(
            [task(0, 4), task(0, 7, 1), task(1, 11, 1), task(1, 11, 1), end]
        )["stages"]
        self.assertFalse(earlier["reconciled"])
        self.assertTrue(latest["reconciled"])
        self.assertEqual(latest["median_ms"], 9)
        self.assertEqual(latest["duration_ms"], 18)
        self.assertEqual(latest["shuffle_read_bytes"], 22)
        self.assertEqual(latest["shuffle_remote_bytes"], 14)
        self.assertEqual(latest["disk_spill_bytes"], 0)
        self.assertIsNone(latest["input_bytes"])

    def test_rotated_and_current_files(self):
        event = {
            "Event": "SparkListenerSQLAdaptiveExecutionUpdate",
            "executionId": 3,
            "physicalPlanDescription": "x" * 1100000 + " RangeJoin",
        }
        data = {
            "eventlog.gz": gzip.compress(json.dumps(event).encode()),
            "eventlog": json.dumps(task(1, 5)).encode(),
        }

        class Download(io.BytesIO):
            mode = None  # Databricks SDK streams expose no usable gzip mode.

        files = SimpleNamespace(
            download=lambda path: SimpleNamespace(contents=Download(data[path]))
        )
        parts = [SimpleNamespace(name=name, path=name) for name in data]
        report = summarize(read_events(files, parts))
        self.assertEqual(report["plan_markers"][3]["latest_adaptive"], ["RangeJoin"])
        self.assertEqual(report["stages"][0]["duration_ms"], 5)
