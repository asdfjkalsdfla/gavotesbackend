"""End-to-end DuckDB tests for ElectionResults, AbsenteeBallots, and DynamoDB serializers."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from gavote.common.duck import connect_duckdb
from gavote.elections.absentee import AbsenteeBallots
from gavote.elections.results import ElectionResults
from gavote.voter_history.process import (
    _city_row_to_dynamo_item,
    _street_row_to_dynamo_item,
    _voter_row_to_dynamo_item,
)


class TestDuckDBPipelines(unittest.TestCase):
    def test_election_results_crosswalk_and_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            results_csv = tmp / "results.csv"
            results_csv.write_text(
                "race,county,precinct,candidate,party,mode,votes\n"
                'Governor,Fulton,"01A North",Dem Cand,democratic,Election Day Votes,100\n'
                'Governor,Fulton,"01A North",Rep Cand,republican,Election Day Votes,60\n'
                'Governor,Fulton,"01A North",Under/Over Votes,other,Election Day Votes,999\n',
                encoding="utf-8",
            )
            map_csv = tmp / "map.csv"
            map_csv.write_text(
                "county,precinct,mapPrecinctName,electionResultsPrecinctName,score\n"
                'FULTON,P01,NORTH,"01A North",100\n',
                encoding="utf-8",
            )
            crosswalk_csv = tmp / "crosswalk.csv"
            crosswalk_csv.write_text(
                "county,source_precinct,target_precinct,weight\n"
                "FULTON,P01,T01,0.75\n"
                "FULTON,P01,T02,0.25\n",
                encoding="utf-8",
            )

            con = connect_duckdb()
            er = ElectionResults(
                con,
                "2026_test",
                "2026-11-03",
                str(results_csv),
                str(map_csv),
                lastUpdated="2026-12-20T00:00:00Z",
                crosswalkFile=str(crosswalk_csv),
            )
            er.summarizeData([["county", "precinct"], ["county"], []])
            er.exportSummaries(output_base=str(tmp / "out"))

            state_data = json.loads((tmp / "out" / "2026_test" / "statewide.json").read_text())
            self.assertEqual(len(state_data), 1)
            race = state_data[0]["races"][0]
            self.assertEqual(race["democratic"], 100)
            self.assertEqual(race["republican"], 60)
            self.assertNotIn("other", race)

            precinct_data = json.loads((tmp / "out" / "2026_test" / "county_precinct.json").read_text())
            by_p = {r["precinct"]: r["races"][0] for r in precinct_data}
            self.assertEqual(by_p["T01"]["democratic"], 75)
            self.assertEqual(by_p["T02"]["democratic"], 25)
            self.assertEqual(by_p["T01"]["republican"], 45)
            self.assertEqual(by_p["T02"]["republican"], 15)

    def test_absentee_ballots_quoted_csv_clamping_and_cumulative_totals(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            ab_dir = tmp / "absentee"
            ab_dir.mkdir()
            # Include a quoted precinct with a comma, a BENHILL county name, an Issued (I) row,
            # and a future date beyond electionDate + 15 days that must clamp to 2026-11-18.
            (ab_dir / "BENHILL.csv").write_text(
                'County,"Voter Registration #","County Precinct","Ballot Status","Ballot Return Date"\n'
                'BENHILL,1001,"CHURCH, NORTH",A,10/20/2026\n'
                'BENHILL,1002,"CHURCH, NORTH",A,10/21/2026\n'
                'BENHILL,1003,"CHURCH, NORTH",I,10/21/2026\n'
                'BENHILL,1004,"CHURCH, NORTH",A,12/01/2026\n',
                encoding="utf-8",
            )
            con = connect_duckdb()
            ab = AbsenteeBallots(
                con,
                "2026_test",
                "2026-11-03",
                str(ab_dir),
                lastUpdated="2026-12-20T00:00:00Z",
            )
            ab.summarizeData([["county", "precinct"], ["county"], []])
            ab.exportSummaries(output_base=str(tmp / "out"))

            county_data = json.loads((tmp / "out" / "2026_test" / "county.json").read_text())
            self.assertEqual(len(county_data), 1)
            self.assertEqual(county_data[0]["county"], "BEN HILL")
            days = county_data[0]["votesByDay"]
            self.assertEqual(
                days,
                [
                    {"votesToDate": 1, "votesOnDate": 1, "DaysFromElection": -14, "DateDT": "2026-10-20"},
                    {"votesToDate": 2, "votesOnDate": 1, "DaysFromElection": -13, "DateDT": "2026-10-21"},
                    {"votesToDate": 3, "votesOnDate": 1, "DaysFromElection": 15, "DateDT": "2026-11-18"},
                ],
            )

    def test_dynamodb_item_serializers_omit_nulls(self) -> None:
        v_item = _voter_row_to_dynamo_item(
            (
                148,
                2026.2,
                "Kenneth",
                None,  # middleName is NULL -> must be omitted
                "Wilbanks",
                "4120",
                "Hwy 105",
                "Baldwin",
                "GA",
                "30511",
                "Banks",
                [
                    {
                        "election": date(2024, 11, 5),
                        "county": 6,
                        "party": "R",
                        "absentee": True,
                        "provisional": False,
                        "supplemental": False,
                    }
                ],
            )
        )
        self.assertEqual(v_item["id"], {"N": "148"})
        self.assertNotIn("middleName", v_item)
        self.assertEqual(v_item["voterHistory"]["L"][0]["M"]["election"], {"S": "2024-11-05"})
        self.assertEqual(v_item["voterHistory"]["L"][0]["M"]["absentee"], {"BOOL": True})

        s_item = _street_row_to_dynamo_item(
            (
                "Appling",
                "Baxley",
                "Acacia Ln",
                [{"id": 10, "firstName": "Jane", "lastName": "Doe", "electionLastVoted": date(2024, 11, 5)}],
            )
        )
        self.assertEqual(s_item["id"], {"S": "Appling_Baxley_Acacia Ln"})
        self.assertEqual(s_item["voters"]["L"][0]["M"]["electionLastVoted"], {"S": "2024-11-05"})

        c_item = _city_row_to_dynamo_item(("Bacon", "Mershon", ["Saluki Rd", "", None, "Falcon Rd"]))
        self.assertEqual(c_item["id"], {"S": "Bacon_Mershon"})
        self.assertEqual(c_item["streets"], {"SS": ["Saluki Rd", "Falcon Rd"]})


if __name__ == "__main__":
    unittest.main()
