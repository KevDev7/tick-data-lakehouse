"""Immutable inputs shared by SDP and classic. Keep the approved revision IDs."""

import hashlib
import json

DATE = "2026-11-30"
ROOT = "s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip"

# Each entry stores the approved metadata and its digest.
SOURCES = {
    "2026-11-30": {
        "trades": {
            "bytes": 3133056714,
            "modified_utc": "2026-12-11T22:51:45+00:00",
            "etag": "939e6107ef5c2481a235d83a69f64482-94",
            "checksum_type": "COMPOSITE",
            "crc32": "PLdE+Q==-94",
            "version": "dcff352453ba8fc5d33833830ad9acdb61d5d7caae19acbcdbd264b0353d8978",
        },
        "quotes": {
            "bytes": 9966801438,
            "modified_utc": "2026-12-11T22:57:22+00:00",
            "etag": "408d0246e8af9e9a454d220e59fa2fe9-298",
            "checksum_type": "COMPOSITE",
            "crc32": "QM/wfg==-298",
            "version": "c0062f98ac726ce87936b51658b4457d38aae9696ddf3f4f1fc3bef77d029171",
        },
    },
    "2026-12-01": {
        "trades": {
            "bytes": 3184405949,
            "modified_utc": "2026-12-11T23:40:27+00:00",
            "etag": "50abbb04fa77a0d5d03e70dc5cbbff0b-95",
            "checksum_type": "COMPOSITE",
            "crc32": "O6s4jQ==-95",
            "version": "2f8dfe9042ea27804fe248776f35cb3fc40fab2a24813c4c192d0b70ccb402de",
        },
        "quotes": {
            "bytes": 8993640912,
            "modified_utc": "2026-12-12T00:01:34+00:00",
            "etag": "d7b7f6653e9df79543f0be7a083c9e73-269",
            "checksum_type": "COMPOSITE",
            "crc32": "pSbxtg==-269",
            "version": "c383047416730ad70e220d8fe1eefbb0a3be7b158bb15416da344036e342d8a2",
        },
    },
    "2026-12-02": {
        "trades": {
            "bytes": 2910593062,
            "modified_utc": "2026-12-12T00:43:24+00:00",
            "etag": "8a57d55cead8a0777e5987611e74b6be-87",
            "checksum_type": "COMPOSITE",
            "crc32": "vgP2Jg==-87",
            "version": "028746ae1998145c5de692a0da488a9b9f9b02b4c379a40612bbcc9b880c9f60",
        },
        "quotes": {
            "bytes": 8357973148,
            "modified_utc": "2026-12-12T00:48:19+00:00",
            "etag": "764292803b2a7c4265c7d4af4a370ecd-250",
            "checksum_type": "COMPOSITE",
            "crc32": "c7C2gw==-250",
            "version": "3aa9757973f9051d760149b7ba28976613bae335c00a3e5542b743fc8d9d9256",
        },
    },
    "2026-12-03": {
        "trades": {
            "bytes": 3191853353,
            "modified_utc": "2026-12-12T01:07:02+00:00",
            "etag": "4260882286ed32a06e6d4015add78257-96",
            "checksum_type": "COMPOSITE",
            "crc32": "fy5pUA==-96",
            "version": "cd296cda8689ed0fe38a90cfed8d40e4ed39a07039bc07c8f426ec65bb2023eb",
        },
        "quotes": {
            "bytes": 10514247194,
            "modified_utc": "2026-12-12T01:12:41+00:00",
            "etag": "d12c836e33f24ab26def730ee4e49563-314",
            "checksum_type": "COMPOSITE",
            "crc32": "fkVeMA==-314",
            "version": "209229ad1fe360ed31a38c1e89b47bef6bdc1b741be21ca3b192e69520977539",
        },
    },
}


def fingerprint(metadata):
    # Preserve the field order used by existing Bronze rows.
    keys = ("path", "modified_utc", "bytes", "etag", "checksum_type", "crc32")
    canonical = json.dumps([metadata[key] for key in keys], separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def source_for(day, feed):
    """Build the one approved path from its date, without listing S3."""
    year, month, _ = day.split("-")
    path = f"{ROOT}/{feed}_v1/{year}/{month}/{day}.csv.gz"
    source = {"path": path, **SOURCES[day][feed]}
    if fingerprint(source) != source["version"]:
        raise ValueError(f"Incorrect manifest entry for {day} {feed}")
    return source
