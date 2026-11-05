"""Regression tests for local-gazetteer fuzzy matching."""

from __future__ import annotations

import pandas as pd
import pytest

from app.location_search import fuzzy_search, load_gazetteer

pytestmark = pytest.mark.needs_data("data/graph/gazetteer.parquet")


@pytest.fixture(scope="module")
def gazetteer() -> pd.DataFrame:
    return load_gazetteer()


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        # Multi-word name ranks by full token coverage.
        ("university of science and technology", "Hong Kong University of Science and Technology"),
        # Tolerates a typo.
        ("univerisyt of science and technology", "Hong Kong University of Science and Technology"),
        ("Whampoa Garden", "Whampoa Garden"),
    ],
)
def test_top_result(gazetteer: pd.DataFrame, query: str, expected: str) -> None:
    rows = fuzzy_search(query, gazetteer, limit=3)
    assert rows, f"no gazetteer result for {query!r}"
    assert expected in rows[0]["display_name"]
