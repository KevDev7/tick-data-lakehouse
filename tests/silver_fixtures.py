"""Run only on synthetic data via Databricks Connect. No table reads or writes."""

import json
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from databricks.connect import DatabricksSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines"))
from bronze.bronze_reader import COLUMNS
from silver import rules as R
from silver.quality import collisions
from silver.staging import stage_trades, stage_quotes

BASE = dict(
    ticker="X",
    conditions=None,
    sip_timestamp=str(R.OPEN),
    tape="1",
    sequence_number="123",
    participant_timestamp=str(R.OPEN - 1),
    trf_timestamp="0",
    trading_date=date.fromisoformat(R.DAY),
    source_file_version="revision",
    ingestion_run_id="fixture",
    ingested_at=datetime(2026, 12, 1),
    source_file_path="fixture",
    _rescued_data=None,
    _corrupt_record=None,
)


def trade(name, **changes):
    row = dict(
        BASE,
        ticker=name,
        id="001",
        exchange="4",
        trf_id="0",
        correction="0",
        price="180.330000",
        size="0.882840",
    )
    return dict(row, **changes)


def quote(name, **changes):
    row = dict(
        BASE,
        ticker=name,
        bid_price="9",
        ask_price="10",
        bid_size="100",
        ask_size="10",
        bid_exchange="1",
        ask_exchange="2",
        conditions="1",
        indicators="1",
    )
    return dict(row, **changes)


def frame(spark, feed, rows):
    schema = ", ".join(f"{col} STRING" for col in COLUMNS[feed])
    return spark.createDataFrame(
        rows,
        schema
        + """, trading_date DATE, source_file_version STRING,
        ingestion_run_id STRING, ingested_at TIMESTAMP, source_file_path STRING,
        _rescued_data STRING, _corrupt_record STRING""",
    )


def trades(spark):
    rows = [
        trade("ok"),
        trade("odd", conditions="14,37,41"),
        trade("auction", conditions="17,41"),
        trade("formt", conditions="12,37"),
        trade("stopped", conditions="27"),
        trade("mixed", conditions="27,37"),
        trade("restricted", conditions="27,15"),
        trade("unconfirmed", conditions="31"),
        trade("both", conditions="27,31"),
        trade("avg", conditions="2"),
        trade("zero", size="0", conditions="38,41"),
        trade("bad", price="1.0000001"),
        trade("overflow", price="1000000000000"),
        trade("bad_code", conditions="14,x"),
        trade("unknown", conditions="999"),
        trade("close", conditions="8"),
        trade("prior", sip_timestamp=str(R.OPEN - 1)),
        trade("late", sip_timestamp=str(R.CLOSE)),
        trade("last", sip_timestamp=str(R.CLOSE - 1)),
        trade("lost", correction="1"),
        trade("reversed", correction="10"),
        trade("reversed", correction="8", sip_timestamp=str(R.OPEN + 1)),
        trade("other_tape", correction="1"),
        trade("other_tape", tape="2", correction="12", sip_timestamp=str(R.OPEN + 2)),
        trade("different_seq", correction="8"),
        trade("different_seq", correction="10", sequence_number="124", sip_timestamp=str(R.OPEN + 3)),
        trade("rescued", _rescued_data="{}"),
        trade("unknown_correction", correction="66"),
        trade("null_sip", sip_timestamp=None),
        trade("tie", correction="1"),
        trade("tie", correction="12"),
        trade("minimum", price="0.000200", size="0.000001"),
    ]
    for name, first, last in [("cancel", 8, 10), ("error", 7, 11), ("fix", 1, 12)]:
        rows += [
            trade(name, correction=str(first), tape="3"),
            trade(name, correction=str(last), tape="3", price="190", sip_timestamp=str(R.CLOSE + 1)),
        ]
    staged = stage_trades(frame(spark, "trades", rows))
    result = staged.collect()
    assert len(result) == len(rows)
    assert sorted(r.ticker for r in result if r.is_volume_eligible) == sorted(
        ["ok", "odd", "auction", "avg", "stopped", "mixed", "last", "fix", "minimum"]
    )
    assert sorted(r.ticker for r in result if r.is_trade_quote_eligible) == sorted(
        ["ok", "odd", "last", "minimum"]
    )
    assert all(r.exclusion_reasons for r in result if not r.is_trade_quote_eligible)
    assert {r.correction_status for r in result if r.ticker == "fix"} == {
        "corrected",
        "correction_message",
    }
    assert all(
        r.correction_status == "unresolved"
        for r in result
        if r.ticker in ["lost", "reversed", "other_tape", "different_seq", "unknown_correction", "tie"]
    )
    by = {r.ticker: r for r in result}
    for ticker in ("unconfirmed", "both"):
        assert "unknown_trade_condition" in by[ticker].exclusion_reasons
        assert 31 in by[ticker].conditions
    assert by["stopped"].exclusion_reasons == ["comparison_excluded"]
    assert by["ok"].id == "001" and by["ok"].trf_timestamp == 0
    assert by["ok"].dollar_value == Decimal("180.330000") * Decimal("0.882840")
    assert by["minimum"].dollar_value == Decimal("0.000000000200")
    assert by["bad"].price is None and by["overflow"].price is None
    assert by["odd"].conditions == [14, 37, 41] and by["ok"].conditions is None
    assert by["last"].sip_timestamp == R.CLOSE - 1 and by["prior"].trading_session == "pre"
    print("Trade fixtures passed", len(rows), staged.dtypes)


def quotes(spark):
    rows = [
        quote("ok"),
        quote("neutral", conditions=None, indicators=None),
        quote("locked", bid_price="10", indicators="5"),
        quote("band", indicators="6"),
        quote("bad", bid_price="bad"),
        quote("cross", bid_price="11"),
        quote("priority", bid_price="12", ask_size="0"),
        quote("unknown", conditions="999"),
        quote("sip", conditions="1,82"),
        quote("one", conditions="2,82"),
        quote("multi", indicators="11,3"),
        quote("nonfirm", conditions="20"),
        quote("late", sip_timestamp=str(R.CLOSE)),
        quote("zero", ask_price="0"),
        quote("invalid", indicators="oops"),
        quote("malformed", _corrupt_record="x"),
        quote("conflict", conditions="1,2"),
        quote("fractional", bid_size="1.5"),
        quote("same"),
        quote("same", sequence_number="124"),
    ]
    staged = stage_quotes(frame(spark, "quotes", rows))
    result = staged.collect()
    assert len(result) == len(rows)
    assert sorted(r.ticker for r in result if r.is_eligible) == sorted(
        ["ok", "neutral", "locked", "band", "sip", "same", "same"]
    )
    assert all(r.exclusion_reasons for r in result if not r.is_eligible)
    by = {r.ticker: r for r in result}
    assert by["priority"].quote_type == "incomplete" and by["cross"].quote_type == "crossed"
    assert by["locked"].quote_type == "locked" and by["locked"].is_at_band and by["band"].is_at_band
    assert by["multi"].indicators == [11, 3] and "outside_band" in by["multi"].exclusion_reasons
    print("Quote fixtures passed", len(rows), staged.dtypes)


def duplicates(spark):
    for feed, make, stage, flag in (
        ("trades", trade, stage_trades, "is_volume_eligible"),
        ("quotes", quote, stage_quotes, "is_eligible"),
    ):
        df = frame(
            spark,
            feed,
            [
                make("copy"),
                make("copy"),
                make("distinct"),
                make("collision"),
                make("collision", conditions="1")
                if feed == "trades"
                else make("collision", bid_size="55"),
            ],
        )
        result = stage(df, collisions(df, feed)).collect()
        assert len(result) == 5 and sum(r.is_duplicate for r in result) == 1
        assert sorted(r.ticker for r in result if r[flag]) == ["copy", "distinct"]
        assert all(
            "event_key_conflict" in r.exclusion_reasons for r in result if r.ticker == "collision"
        )
        print(feed, "collision checks passed")


def observed_combinations(spark):
    # Reconstruct one synthetic regular, valid report for each Phase 4 code list.
    # The oracle below is independent of the production reference dictionaries.
    cases = json.loads(Path(__file__).with_name("phase4_combinations.json").read_text())
    trade_rows = [trade(str(i), conditions=text or None) for i, text in enumerate(cases["trades"])]
    quote_rows = [
        quote(str(i), conditions=cond or None, indicators=ind or None)
        for i, (cond, ind) in enumerate(cases["quotes"])
    ]
    assert len(trade_rows) == 96 and len(quote_rows) == 40
    actual = stage_trades(frame(spark, "trades", trade_rows)).collect()
    assert len(actual) == 96
    for row in actual:
        text = cases["trades"][int(row.ticker)]
        values = {int(x) for x in text.split(",") if x}
        assert row.is_volume_eligible == values.isdisjoint({8, 12, 13, 15, 16, 38}), text
        assert row.is_trade_quote_eligible == (values <= {14, 37, 41}), text
        assert "unknown_trade_condition" not in row.exclusion_reasons
    actual = stage_quotes(frame(spark, "quotes", quote_rows)).collect()
    assert len(actual) == 40
    for row in actual:
        cond, ind = cases["quotes"][int(row.ticker)]
        assert row.is_eligible == (cond in ("", "1", "1,82") and ind in ("", "1", "5", "6")), (cond, ind)
        assert row.is_at_band == (ind in ("5", "6"))
        assert not any(reason.startswith("unknown") for reason in row.exclusion_reasons)
    print("All 96 trade and 40 quote code combinations passed")


if __name__ == "__main__":
    spark = DatabricksSession.builder.serverless().profile("tick-data-lakehouse").getOrCreate()
    try:
        trades(spark)
        quotes(spark)
        duplicates(spark)
        observed_combinations(spark)
    finally:
        spark.stop()
        print("Spark stopped")
