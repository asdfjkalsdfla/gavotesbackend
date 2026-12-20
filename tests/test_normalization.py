"""Unit tests for shared county/precinct normalization and matching."""

from __future__ import annotations

import unittest

import pandas as pd

from gavote.common.normalization import (
    build_county_precinct_index,
    match_precinct,
    normalize_county_display,
    normalize_county_upper,
    normalize_precinct_name,
)


class TestCountyAndPrecinctNormalization(unittest.TestCase):
    def test_normalize_county_display(self) -> None:
        self.assertEqual(normalize_county_display("DEKALB"), "Dekalb")
        self.assertEqual(normalize_county_display("benhill"), "Ben Hill")
        self.assertEqual(normalize_county_display("JEFFDAVIS"), "Jeff Davis")
        self.assertEqual(normalize_county_display("mcduffie"), "Mcduffie")
        self.assertEqual(normalize_county_display("  fulton  "), "Fulton")
        self.assertEqual(normalize_county_display(None), "")

    def test_normalize_county_upper(self) -> None:
        self.assertEqual(normalize_county_upper("benhill"), "BEN HILL")
        self.assertEqual(normalize_county_upper("Benhill County"), "BEN HILL")
        self.assertEqual(normalize_county_upper("jeffdavis"), "JEFF DAVIS")
        self.assertEqual(normalize_county_upper("  Cobb "), "COBB")

    def test_normalize_precinct_name_expands_abbreviations_and_strips_parens(self) -> None:
        self.assertEqual(
            normalize_precinct_name("St. Paul Bapt. Ch. (DEC)"),
            "SAINT PAUL BAPTIST CHURCH",
        )
        self.assertEqual(
            normalize_precinct_name("N. Fulton Comm Rec Ctr"),
            "NORTH FULTON COMMUNITY RECREATION CENTER",
        )

    def test_match_precinct_stages(self) -> None:
        df = pd.DataFrame(
            [
                {"precinct": "01A", "precinctName": "NORTH COMMUNITY CENTER"},
                {"precinct": "02B", "precinctName": "SAINT PAUL CHURCH"},
                {"precinct": "1-01C", "precinctName": "FIRST DISTRICT"},
                {"precinct": "007", "precinctName": "WEST LIBRARY"},
            ]
        )
        df["normLabel"] = df["precinctName"].apply(normalize_precinct_name)
        idx = build_county_precinct_index(df)

        # Manual override wins
        m = match_precinct("ANYTHING", idx, manual_override_id="02B")
        self.assertEqual(m.precinct_id, "02B")
        self.assertEqual(m.score, 100.0)

        # Exact ID
        m = match_precinct("01a", idx)
        self.assertEqual(m.precinct_id, "01A")
        self.assertEqual(m.score, 100.0)

        # Leading-zero stripped ID
        m = match_precinct("7", idx)
        self.assertEqual(m.precinct_id, "007")
        self.assertEqual(m.score, 100.0)

        # Normalized precinct name
        m = match_precinct("N. Comm. Ctr. (ATL)", idx)
        self.assertEqual(m.precinct_id, "01A")
        self.assertEqual(m.score, 99.0)

        # Leading-token with C suffix
        m = match_precinct("1-01 First District Hall", idx)
        self.assertEqual(m.precinct_id, "1-01C")
        self.assertEqual(m.score, 98.0)

        # Fuzzy name match
        m = match_precinct("West Libry", idx)
        self.assertEqual(m.precinct_id, "007")
        self.assertGreaterEqual(m.score, 75.0)

    def test_single_precinct_county_matches_automatically(self) -> None:
        df = pd.DataFrame([{"precinct": "ONLY1", "precinctName": "COURTHOUSE"}])
        df["normLabel"] = df["precinctName"].apply(normalize_precinct_name)
        idx = build_county_precinct_index(df)
        m = match_precinct("UNKNOWN LABEL", idx)
        self.assertEqual(m.precinct_id, "ONLY1")
        self.assertEqual(m.score, 100.0)


if __name__ == "__main__":
    unittest.main()
