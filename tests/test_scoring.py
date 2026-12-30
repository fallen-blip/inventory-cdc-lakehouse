"""The parts that judge the run. If these are wrong, a pass means nothing. No Spark needed."""

from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from stockcdc.contracts import load_contracts
from stockcdc.evaluate import percentile, score_warnings
from stockcdc.verify import compare, wrong

T = datetime(2026, 1, 10, tzinfo=timezone.utc)


def h(n):
    return T + timedelta(hours=n)


def test_compare_finds_every_kind_of_difference():
    expected = {(1,): {"a": 1}, (2,): {"a": 2}, (3,): {"a": None}}
    actual = {(1,): {"a": 1}, (2,): {"a": 9}, (4,): {"a": 4}}
    result = compare(expected, actual)
    assert (result["missing"], result["unexpected"], result["different"], wrong(result)) == (1, 1, 1, 3)


def test_compare_ignores_format_but_not_a_missing_column():
    ist = timezone(timedelta(hours=5, minutes=30))
    expected = {(1,): {"price": Decimal("9.90"), "at": T, "promo": "01"}}
    same = {(1,): {"price": Decimal("9.9"), "at": T.astimezone(ist), "promo": "01"}}
    assert wrong(compare(expected, same)) == 0
    del same[(1,)]["promo"]
    assert wrong(compare(expected, same)) == 1


def test_a_warning_counts_only_if_it_was_open_before_the_stockout():
    truth = {("A", "L1"): [h(10)], ("B", "L1"): [h(10)], ("C", "L1"): [h(10)]}
    warnings = [(("A", "L1"), h(4), None),    # open in time, 6 hours of notice
                (("B", "L1"), h(11), None),   # too late
                (("C", "L1"), h(1), h(2)),    # closed again before it happened
                (("D", "L1"), h(1), None)]    # nothing happened
    score = score_warnings(warnings, truth, end=h(20))
    assert (score["stockouts"], score["caught"], score["warnings"], score["useful"]) == (3, 1, 4, 1)
    assert score["median_notice_hours"] == 6


def test_percentile_reads_tenths_of_a_second():
    counts = Counter({10: 50, 20: 45, 300: 5})
    assert (percentile(counts, .5), percentile(counts, .95), percentile(counts, 1.0)) == (1.0, 2.0, 30.0)


def test_contract_must_contain_its_key(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text("tables: {t: {key: [id], columns: {name: {type: string}}}}")
    with pytest.raises(ValueError, match="id"):
        load_contracts(path)
