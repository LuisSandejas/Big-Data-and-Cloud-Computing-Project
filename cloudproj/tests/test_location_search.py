"""Regression tests for generic local-gazetteer fuzzy matching."""

from app.location_search import fuzzy_search, load_gazetteer


def _top(query: str) -> dict:
    rows = fuzzy_search(query, load_gazetteer(), limit=3)
    assert rows, f"no gazetteer result for {query!r}"
    return rows[0]


def test_multiword_place_name_ranks_by_full_token_coverage() -> None:
    result = _top("university of science and technology")
    assert "Hong Kong University of Science and Technology" in result["display_name"]


def test_multiword_place_name_tolerates_typo() -> None:
    result = _top("univerisyt of science and technology")
    assert "Hong Kong University of Science and Technology" in result["display_name"]


def test_second_multiword_place_name() -> None:
    result = _top("Whampoa Garden")
    assert "Whampoa Garden" in result["display_name"]
