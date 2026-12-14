"""Shared S3 metadata checks for classic Bronze and optional local diagnostics."""

import argparse
import json
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

sdp_path = str(Path(__file__).resolve().parents[1] / "sdp")
if sdp_path not in sys.path:
    sys.path.insert(0, sdp_path)
from bronze.source_manifest import SOURCES, fingerprint


def verify(feed, head, day):
    objects, versions = SOURCES[day]
    expected = objects[feed]
    modified = head["LastModified"]
    if isinstance(modified, str):  # AWS CLI returns text, boto3 returns a datetime.
        modified = datetime.fromisoformat(modified)
    observed = {
        "path": expected["path"],
        "modified_utc": modified.astimezone(timezone.utc).isoformat(),
        "bytes": head["ContentLength"],
        "etag": head["ETag"].strip('"'),
        "checksum_type": head["ChecksumType"],
        "crc32": head["ChecksumCRC32"],
    }
    version = fingerprint(observed)
    if observed != expected or version != versions[feed]:
        raise ValueError(f"{feed} differs from approved revision")
    return version


def verify_pair(s3, day):
    """Check both approved revisions, including on a no-op replay."""
    objects, _ = SOURCES[day]
    for feed in ("trades", "quotes"):
        uri = urlsplit(objects[feed]["path"])
        head = s3.head_object(
            Bucket=uri.netloc, Key=uri.path.lstrip("/"), ChecksumMode="ENABLED"
        )
        print(day, feed, verify(feed, head, day))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["before", "after"])
    parser.add_argument(
        "--trading-date", choices=sorted(SOURCES),
        help="Check one approved pair in YYYY-MM-DD format. Default: all approved dates.",
    )
    args = parser.parse_args()
    days = [args.trading_date] if args.trading_date else sorted(SOURCES)
    for day in days:
        objects, _ = SOURCES[day]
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
    print("Verified dates", ", ".join(days), datetime.now(timezone.utc).isoformat())
    if args.stage == "before":
        print("tick.ingestion_run_id =", uuid.uuid4())


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(
            f"STOP. Cannot verify source pair. Investigate before running or accepting. {exc}"
        )
