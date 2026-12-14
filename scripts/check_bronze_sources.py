"""Run before and after a manual update. One HeadObject per approved file, no source reads."""

import argparse
import json
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines/bronze"))
from source_manifest import SOURCES, fingerprint


def verify(feed, head, day):
    OBJECTS, VERSIONS = SOURCES[day]
    expected = OBJECTS[feed]
    modified = datetime.fromisoformat(head["LastModified"]).astimezone(timezone.utc)
    observed = {
        "path": expected["path"],
        "modified_utc": modified.isoformat(),
        "bytes": head["ContentLength"],
        "etag": head["ETag"].strip('"'),
        "checksum_type": head["ChecksumType"],
        "crc32": head["ChecksumCRC32"],
    }
    version = fingerprint(observed)
    if observed != expected or version != VERSIONS[feed]:
        raise ValueError(f"{feed} differs from approved revision")
    return version


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["before", "after"])
    args = parser.parse_args()
    for day, (objects, _) in SOURCES.items():
        for feed, obj in objects.items():
            uri = urlsplit(obj["path"])
            raw = subprocess.check_output(
                [
                    "aws",
                    "s3api",
                    "head-object",
                    "--bucket",
                    uri.netloc,
                    "--key",
                    uri.path.lstrip("/"),
                    "--checksum-mode",
                    "ENABLED",
                    "--region",
                    "us-east-1",
                    "--output",
                    "json",
                    "--no-cli-pager",
                ]
            )
            print(day, feed, verify(feed, json.loads(raw), day))
    print("All approved revisions verified", datetime.now(timezone.utc).isoformat())
    if args.stage == "before":
        print("tick.ingestion_run_id =", uuid.uuid4())


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(
            f"STOP. Cannot verify source pair. Investigate before running or accepting. {exc}"
        )
