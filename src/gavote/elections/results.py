"""Election results DuckDB summarization pipeline."""

from __future__ import annotations

import glob
import os
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

import duckdb

from gavote.common.duck import connect_duckdb, format_level_name, write_json_array


def _resolve_input_files(files: str | list[str]) -> list[str]:
    if isinstance(files, list):
        return files
    if os.path.isdir(files):
        return sorted(glob.glob(os.path.join(files, "*.csv")))
    return [files]


class ElectionResults:
    def __init__(
        self,
        con: duckdb.DuckDBPyConnection | None,
        election: str,
        electionDate: str,
        files: str | list[str],
        fileMapNamesToIDs: str,
        lastUpdated: str | None = None,
        crosswalkFile: str | None = None,
    ):
        self.con = con if con is not None else connect_duckdb()
        self.election = election
        self.electionDate = electionDate
        self.files = _resolve_input_files(files)
        self.fileMapNamesToIDs = fileMapNamesToIDs
        self.crosswalkFile = crosswalkFile
        self._cleansed_table: str | None = None
        self.summaries: dict[str, list[dict[str, Any]]] = {}
        self.lastUpdated = lastUpdated or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def cleanseBaseData(self) -> None:
        table_name = f"_er_cleansed_{abs(hash((self.election, id(self))))}"

        # Pivot party votes cleanly via conditional aggregation (no fake row needed)
        self.con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _er_pivoted AS
            SELECT
                race,
                UPPER(TRIM(CAST(county AS VARCHAR))) AS county,
                CAST(precinct AS VARCHAR) AS electionResultsPrecinctName,
                mode,
                SUM(CAST(votes AS DOUBLE)) FILTER (WHERE party = 'democratic') AS democratic,
                SUM(CAST(votes AS DOUBLE)) FILTER (WHERE party = 'republican') AS republican,
                SUM(CAST(votes AS DOUBLE)) FILTER (WHERE party = 'other') AS other
            FROM read_csv(?, delim=',', quote='"', escape='"', header=true, ignore_errors=true)
            WHERE candidate IS DISTINCT FROM 'Under/Over Votes'
            GROUP BY race, UPPER(TRIM(CAST(county AS VARCHAR))), CAST(precinct AS VARCHAR), mode
            """,
            [self.files],
        )

        # Step 1: Map election result precinct names to same-year shapefile precinct IDs
        self.con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _er_map AS
            SELECT
                UPPER(TRIM(CAST(county AS VARCHAR))) AS county,
                CAST(electionResultsPrecinctName AS VARCHAR) AS electionResultsPrecinctName,
                UPPER(TRIM(CAST(precinct AS VARCHAR))) AS precinct
            FROM read_csv(?, header=true, all_varchar=true)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY UPPER(TRIM(CAST(county AS VARCHAR))), CAST(electionResultsPrecinctName AS VARCHAR)
                ORDER BY 1
            ) = 1
            """,
            [self.fileMapNamesToIDs],
        )

        if self.crosswalkFile:
            self.con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _er_crosswalk AS
                SELECT
                    UPPER(TRIM(CAST(county AS VARCHAR))) AS county,
                    UPPER(TRIM(CAST(source_precinct AS VARCHAR))) AS source_precinct,
                    UPPER(TRIM(CAST(target_precinct AS VARCHAR))) AS target_precinct,
                    CAST(weight AS DOUBLE) AS weight
                FROM read_csv(?, header=true)
                """,
                [self.crosswalkFile],
            )
            self.con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {table_name} AS
                WITH mapped AS (
                    SELECT
                        p.race,
                        p.county,
                        p.electionResultsPrecinctName,
                        p.mode,
                        m.precinct,
                        p.democratic,
                        p.republican,
                        p.other
                    FROM _er_pivoted p
                    LEFT JOIN _er_map m
                      ON p.county = m.county
                     AND p.electionResultsPrecinctName = m.electionResultsPrecinctName
                )
                SELECT
                    mapped.race,
                    mapped.county,
                    mapped.electionResultsPrecinctName,
                    mapped.mode,
                    COALESCE(cw.target_precinct, mapped.precinct) AS precinct,
                    mapped.democratic * COALESCE(cw.weight, 1.0) AS democratic,
                    mapped.republican * COALESCE(cw.weight, 1.0) AS republican,
                    mapped.other * COALESCE(cw.weight, 1.0) AS other
                FROM mapped
                LEFT JOIN _er_crosswalk cw
                  ON mapped.county = cw.county
                 AND mapped.precinct = cw.source_precinct
                """
            )
        else:
            self.con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {table_name} AS
                SELECT
                    p.race,
                    p.county,
                    p.electionResultsPrecinctName,
                    p.mode,
                    m.precinct,
                    p.democratic,
                    p.republican,
                    p.other
                FROM _er_pivoted p
                LEFT JOIN _er_map m
                  ON p.county = m.county
                 AND p.electionResultsPrecinctName = m.electionResultsPrecinctName
                """
            )

        self._cleansed_table = table_name

    def summarizeDataAtLevel(self, level: list[str]) -> list[dict[str, Any]]:
        if self._cleansed_table is None:
            self.cleanseBaseData()

        level_name = format_level_name(level)
        group_cols = ["race", *level, "mode"]
        select_cols = ", ".join(group_cols)

        rows = self.con.execute(
            f"""
            SELECT
                {select_cols},
                CAST(ROUND(SUM(democratic)) AS BIGINT) AS democratic,
                CAST(ROUND(SUM(republican)) AS BIGINT) AS republican,
                CAST(ROUND(SUM(other)) AS BIGINT) AS other
            FROM {self._cleansed_table}
            GROUP BY {select_cols}
            ORDER BY {select_cols}
            """
        ).fetchall()

        # Group by level key -> race -> list of mode records (omitting NULL party fields like Spark to_json)
        n_level = len(level)
        nested: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for row in rows:
            race = row[0]
            level_key = tuple(row[1 : 1 + n_level])
            mode = row[1 + n_level]
            dem, rep, oth = row[2 + n_level], row[3 + n_level], row[4 + n_level]

            mode_entry: dict[str, Any] = {"mode": mode}
            if dem is not None:
                mode_entry["democratic"] = int(dem)
            if rep is not None:
                mode_entry["republican"] = int(rep)
            if oth is not None:
                mode_entry["other"] = int(oth)
            nested[level_key][race].append(mode_entry)

        records: list[dict[str, Any]] = []
        for level_key, races_map in nested.items():
            races_list: list[dict[str, Any]] = []
            for race, modes in races_map.items():
                race_obj: dict[str, Any] = {"race": race}
                for party in ("democratic", "republican", "other"):
                    vals = [m[party] for m in modes if party in m]
                    if vals:
                        race_obj[party] = sum(vals)
                race_obj["resultsByMode"] = modes
                races_list.append(race_obj)

            rec: dict[str, Any] = {}
            for col_name, col_val in zip(level, level_key, strict=True):
                if col_val is not None:
                    rec[col_name] = col_val
            rec["races"] = races_list
            rec["lastUpdated"] = self.lastUpdated
            records.append(rec)

        self.summaries[level_name] = records
        return records

    def summarizeData(self, gbLevels: list[list[str]]) -> None:
        for level in gbLevels:
            self.summarizeDataAtLevel(level)

    def exportSummaries(self, output_base: str = "./data/electionResultsSummary") -> None:
        for summary_name, records in self.summaries.items():
            write_json_array(records, os.path.join(output_base, self.election, f"{summary_name}.json"))
