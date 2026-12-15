"""Regular session policy. Code namespaces are independent. No network calls in SDP.

Source: https://massive.com/glossary/conditions-indicators (public Update Volume
column, not the authenticated API). Project decisions: spec §3.3. Applies to
Massive US stock SIP tapes 1–3. Cross-tape correction semantics are inferred.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

TRADE_VERSION = "2026-12-13.2"
# Code: (meaning, provider volume, project treatment)
TRADES = {
    2: ("average price", True, "activity"),
    7: ("cash sale", True, "activity"),
    8: ("closing print", True, "closing"),
    9: ("cross", True, "activity"),
    10: ("derivatively priced", True, "activity"),
    12: ("Form T", True, "extended"),
    13: ("extended out of sequence", True, "extended"),
    14: ("intermarket sweep", True, "comparison"),
    15: ("official close", False, "official"),
    16: ("official open", False, "official"),
    17: ("opening trade", True, "opening"),
    18: ("reopening trade", True, "opening"),
    22: ("prior reference", True, "activity"),
    27: ("stopped stock", True, "activity"),
    29: ("seller", True, "activity"),
    # 31 has no confirmed trade mapping. Leave unknown to preserve the flag.
    32: ("sold out", True, "activity"),
    35: ("stock option", True, "activity"),
    37: ("odd lot", True, "comparison"),
    38: ("corrected close", False, "official"),
    41: ("trade-through exemption", True, "comparison"),
    52: ("contingent", True, "activity"),
    53: ("qualified contingent", True, "activity"),
}

# Derive both implementations' eligibility lists from the same reference.
COMPARISON_CODES = [code for code, (_, _, mode) in TRADES.items() if mode == "comparison"]
EXTENDED_CODES = [code for code, (_, _, mode) in TRADES.items() if mode == "extended"]
CLOSING_CODES = [code for code, (_, _, mode) in TRADES.items() if mode == "closing"]
OFFICIAL_CODES = [code for code, (_, updates_volume, _) in TRADES.items() if not updates_volume]

CORRECTION_VERSION = "2026-12-13.1"
# Ordinary code 0 must stand alone. Values are statuses in SIP order.
PAIRS = {
    (8, 10): ("canceled", "cancel_message"),
    (7, 11): ("erroneous", "error_message"),
    (1, 12): ("corrected", "correction_message"),
}

QUOTE_VERSION = "2026-12-13.1"
QUOTES = {
    1: "two_sided",
    2: "one_sided",
    13: "opening",
    14: "closing",
    19: "closed",
    20: "non_firm",
    82: "sip_generated",
}
# Null is neutral. 82 is a modifier, not a standalone type.
ALLOWED_QUOTES = ("", "1", "1,82")
KNOWN_QUOTES = ALLOWED_QUOTES + ("2", "2,82", "13", "14", "19", "20")

INDICATOR_VERSION = "2026-12-13.1"
INDICATORS = {
    1: "executable",
    2: "bid_below",
    3: "ask_above",
    4: "outside_both",
    5: "bid_at_upper",
    6: "ask_at_lower",
    7: "bid_at_upper_ask_above",
    8: "ask_at_lower_bid_below",
    11: "bid_above",
}
KNOWN_INDICATORS = ("", "1", "2", "3", "4", "5", "6", "7", "8", "3,11")
ALLOWED_INDICATORS = ("", "1", "5", "6")

# Approved sessions share regular hours and UTC offset. Use integer UTC nanoseconds at boundaries.
DAY = "2026-11-30"
NEXT_DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")


def boundary(hour, minute=0):
    dt = datetime.fromisoformat(DAY).replace(hour=hour, minute=minute, tzinfo=NY)
    return int(dt.timestamp()) * 1_000_000_000


DAY_START, OPEN, CLOSE = boundary(0), boundary(9, 30), boundary(16)
DAY_END = DAY_START + 86_400_000_000_000  # Normal 24-hour date, no DST transition.


def session_time(first_day_ns):
    """Map a November 30 boundary to the row's admitted session in integer ns."""
    from pyspark.sql import functions as F

    # Within this consecutive full-session sample, ET stays at UTC-5.
    days = F.datediff(F.col("trading_date"), F.lit(DAY).cast("date"))
    return F.lit(first_day_ns) + days.cast("long") * 86_400_000_000_000
