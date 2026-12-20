"""Unit tests for voter history deterministic address/name normalization."""

from __future__ import annotations

import unittest

from gavote.voter_history.normalize import (
    extract_zip5,
    normalize_city_deterministic,
    normalize_county,
    normalize_person_name,
    normalize_street_deterministic,
    parse_street_parts,
)


class TestVoterHistoryNormalize(unittest.TestCase):
    def test_normalize_county(self) -> None:
        self.assertEqual(normalize_county("benhill"), "Ben Hill")
        self.assertEqual(normalize_county("JEFFDAVIS"), "Jeff Davis")
        self.assertEqual(normalize_county("dekalb"), "Dekalb")
        self.assertEqual(normalize_county("mcintosh"), "Mcintosh")
        self.assertEqual(normalize_county("FULTON"), "Fulton")
        self.assertIsNone(normalize_county("   "))

    def test_normalize_city_deterministic(self) -> None:
        self.assertEqual(normalize_city_deterministic("st. marys"), "Saint Marys")
        self.assertEqual(normalize_city_deterministic("mt airy"), "Mount Airy")
        self.assertEqual(normalize_city_deterministic("ft. valley"), "Fort Valley")
        self.assertEqual(normalize_city_deterministic("e dublin"), "East Dublin")
        self.assertEqual(normalize_city_deterministic("w. point"), "West Point")
        self.assertEqual(normalize_city_deterministic("mcdonough"), "McDonough")
        self.assertEqual(normalize_city_deterministic("macon"), "Macon")
        self.assertIsNone(normalize_city_deterministic("30309"))
        self.assertIsNone(normalize_city_deterministic(""))

    def test_normalize_street_deterministic(self) -> None:
        self.assertEqual(
            normalize_street_deterministic("Peachtree Rd Rd Rd Ne"),
            "Peachtree Rd NE",
        )
        self.assertEqual(
            normalize_street_deterministic("Peachtree Road Ne Rd"),
            "Peachtree Rd NE",
        )
        self.assertEqual(
            normalize_street_deterministic("Piedmont Avenue Ave Ne"),
            "Piedmont Ave NE",
        )
        self.assertEqual(
            normalize_street_deterministic("1ST STREET SW"),
            "1st St SW",
        )
        self.assertEqual(
            normalize_street_deterministic("Montgomery St #2"),
            "Montgomery St",
        )
        self.assertEqual(
            normalize_street_deterministic("Forest Service Rd #1044"),
            "Forest Service Rd 1044",
        )
        self.assertEqual(
            normalize_street_deterministic("North Peachtree Rd"),
            "N Peachtree Rd",
        )
        self.assertEqual(
            normalize_street_deterministic("North Ave NE"),
            "North Ave NE",
        )
        self.assertEqual(
            normalize_street_deterministic("St Clair Dr"),
            "Saint Clair Dr",
        )

    def test_extract_zip5(self) -> None:
        self.assertEqual(extract_zip5("30309-1234"), "30309")
        self.assertEqual(extract_zip5("30075"), "30075")
        self.assertEqual(extract_zip5("ABC"), "")
        self.assertEqual(extract_zip5(None), "")

    def test_normalize_person_name(self) -> None:
        self.assertEqual(normalize_person_name("MCDONALD"), "McDonald")
        self.assertEqual(normalize_person_name("O'BRIEN"), "O'Brien")

    def test_parse_street_parts(self) -> None:
        pre_dir, core, suffix, post_dir = parse_street_parts("N Peachtree Rd NE")
        self.assertEqual(pre_dir, "N")
        self.assertEqual(core, "Peachtree")
        self.assertEqual(suffix, "Rd")
        self.assertEqual(post_dir, "NE")


if __name__ == "__main__":
    unittest.main()
