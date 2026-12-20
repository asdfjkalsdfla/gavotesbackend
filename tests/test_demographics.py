"""Tests for Census ACS demographic allocation and median income interpolation."""

from __future__ import annotations

import unittest

import pandas as pd

from gavote.geo.demographics import (
    INCOME_BRACKETS,
    allocate_demographics,
    interpolate_median_income,
)


class TestDemographicsAllocation(unittest.TestCase):
    def test_interpolate_median_income_exact_midpoint(self) -> None:
        # 50 households in $50k-$60k and 50 households in $60k-$75k -> median at exact $60k boundary
        counts = [0.0] * len(INCOME_BRACKETS)
        counts[9] = 50.0  # inc_011: 50k-60k
        counts[10] = 50.0  # inc_012: 60k-75k
        self.assertEqual(interpolate_median_income(counts), 60000)

    def test_interpolate_median_income_within_bracket(self) -> None:
        # 25 in $50k-$60k, 50 in $60k-$75k, 25 in $75k-$100k -> 50th is halfway through $60k-$75k = $67,500
        counts = [0.0] * len(INCOME_BRACKETS)
        counts[9] = 25.0
        counts[10] = 50.0
        counts[11] = 25.0
        self.assertEqual(interpolate_median_income(counts), 67500)

    def test_interpolate_median_income_empty_returns_none(self) -> None:
        self.assertIsNone(interpolate_median_income([0.0] * len(INCOME_BRACKETS)))

    def test_allocate_demographics_preserves_totals_and_splits_block_group(self) -> None:
        acs_row = {
            "bg_geoid": "131210001001",
            "pop": 1000.0,
            "vap": 800.0,
            "white": 400.0,
            "black": 350.0,
            "hispanic": 150.0,
            "asian": 60.0,
            "other": 40.0,
            "male": 480.0,
            "female": 520.0,
            "age18to29": 200.0,
            "age30to44": 250.0,
            "age45to64": 200.0,
            "age65Plus": 150.0,
            "eduPop25Plus": 700.0,
            "college": 350.0,
            "households": 400.0,
        }
        for name, _, _ in INCOME_BRACKETS:
            acs_row[name] = 0.0
        acs_row["inc_012"] = 400.0  # $60k-$75k -> midpoint $67,500

        acs_df = pd.DataFrame([acs_row])
        weights_df = pd.DataFrame(
            [
                {
                    "bg_geoid": "131210001001",
                    "county": "FULTON",
                    "precinct": "P1",
                    "pop_weight": 0.75,
                    "housing_weight": 0.50,
                },
                {
                    "bg_geoid": "131210001001",
                    "county": "FULTON",
                    "precinct": "P2",
                    "pop_weight": 0.25,
                    "housing_weight": 0.50,
                },
            ]
        )
        precincts_df = pd.DataFrame(
            [
                {"county": "FULTON", "precinct": "P1"},
                {"county": "FULTON", "precinct": "P2"},
                {"county": "FULTON", "precinct": "EMPTY"},
            ]
        )

        prec_rows, county_rows, state_rows = allocate_demographics(
            acs_df, weights_df, precincts_df, source_label="ACS 5-Year (2020-2024)"
        )

        by_id = {r["id"]: r for r in prec_rows}
        self.assertEqual(by_id["FULTON##P1"]["pop"], 750)
        self.assertEqual(by_id["FULTON##P1"]["households"], 200)
        self.assertEqual(by_id["FULTON##P1"]["college"], 262)
        self.assertEqual(by_id["FULTON##P1"]["medianIncome"], 67500)
        self.assertEqual(by_id["FULTON##P2"]["pop"], 250)
        self.assertEqual(by_id["FULTON##EMPTY"]["pop"], 0)
        self.assertNotIn("medianIncome", by_id["FULTON##EMPTY"])

        self.assertEqual(len(county_rows), 1)
        self.assertEqual(county_rows[0]["id"], "FULTON")
        self.assertEqual(county_rows[0]["pop"], 1000)
        self.assertEqual(county_rows[0]["households"], 400)

        self.assertEqual(len(state_rows), 1)
        self.assertEqual(state_rows[0]["id"], "GA")
        self.assertEqual(state_rows[0]["pop"], 1000)


if __name__ == "__main__":
    unittest.main()
