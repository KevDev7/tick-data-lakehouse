"""Approved immutable inputs. Replacing an entry requires a separate revision review."""
import hashlib
import json

DATE = "2026-11-30"
ROOT = "s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip"
OBJECTS = {
    "trades": {
        "path": f"{ROOT}/trades_v1/2026/11/{DATE}.csv.gz",
        "modified_utc": "2026-12-11T22:51:45+00:00",
        "bytes": 3133056714,
        "etag": "939e6107ef5c2481a235d83a69f64482-94",
        "checksum_type": "COMPOSITE",
        "crc32": "PLdE+Q==-94",
    },
    "quotes": {
        "path": f"{ROOT}/quotes_v1/2026/11/{DATE}.csv.gz",
        "modified_utc": "2026-12-11T22:57:22+00:00",
        "bytes": 9966801438,
        "etag": "408d0246e8af9e9a454d220e59fa2fe9-298",
        "checksum_type": "COMPOSITE",
        "crc32": "QM/wfg==-298",
    },
}


def fingerprint(metadata):
    # Match Phase 1 exactly. A compact JSON array fixes field order and types.
    keys = ("path", "modified_utc", "bytes", "etag", "checksum_type", "crc32")
    canonical = json.dumps([metadata[key] for key in keys], separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


VERSIONS = {
    "trades": "dcff352453ba8fc5d33833830ad9acdb61d5d7caae19acbcdbd264b0353d8978",
    "quotes": "c0062f98ac726ce87936b51658b4457d38aae9696ddf3f4f1fc3bef77d029171",
}
