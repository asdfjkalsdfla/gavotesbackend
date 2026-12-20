"""Absentee ballot DuckDB summarization pipeline."""

from __future__ import annotations

import glob
import os
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

import duckdb

from gavote.common.duck import connect_duckdb, format_level_name, write_json_array


def _resolve_absentee_files(files: str | list[str]) -> list[str]:
    if isinstance(files, list):
        return files
    if os.path.isdir(files):
        csv_files = sorted(glob.glob(os.path.join(files, "*.csv")))
        if len(csv_files) > 1:
            csv_files = [f for f in csv_files if os.path.basename(f).upper() != "STATEWIDE.CSV"]
        if csv_files:
            return csv_files
    return [files]


class AbsenteeBallots:
    def __init__(
        self,
        con: duckdb.DuckDBPyConnection | None,
        election: str,
        electionDate: str,
        files: str | list[str],
        idOverridesFile: str | bool = False,
        lastUpdated: str | None = None,
        crosswalkFile: str | None = None,
    ):
        self.con = con if con is not None else connect_duckdb()
        self.election = election
        self.electionDate = electionDate
        self.files = _resolve_absentee_files(files)
        self.idOverridesFile = idOverridesFile if isinstance(idOverridesFile, str) else None
        self.crosswalkFile = crosswalkFile
        self._cleansed_table: str | None = None
        self.summaries: dict[str, list[dict[str, Any]]] = {}
        self.lastUpdated = lastUpdated or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def cleanseBaseData(self) -> None:
        table_name = f"_ab_cleansed_{abs(hash((self.election, id(self))))}"

        self.con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _ab_base AS
            WITH params AS (
                SELECT LEAST(
                    CAST(? AS DATE) - INTERVAL 1 DAY,
                    CAST(? AS DATE) + INTERVAL 15 DAY
                )::DATE AS max_allowed_date
            ),
            parsed AS (
                SELECT
                    CASE
                        WHEN UPPER(TRIM(County)) LIKE 'BENHILL%' THEN 'BEN HILL'
                        WHEN UPPER(TRIM(County)) LIKE 'JEFFDAVIS%' THEN 'JEFF DAVIS'
                        ELSE UPPER(TRIM(County))
                    END AS county,
                    CAST("County Precinct" AS VARCHAR) AS raw_precinct,
                    TRY_STRPTIME("Ballot Return Date", '%m/%d/%Y')::DATE AS raw_date,
                    "Voter Registration #" AS voter_reg
                FROM read_csv(?, delim=',', quote='"', escape='"', header=true, all_varchar=true, ignore_errors=true)
                WHERE "Ballot Status" = 'A'
            )
            SELECT
                p.county,
                p.raw_precinct,
                CASE
                    WHEN p.raw_date > params.max_allowed_date THEN params.max_allowed_date
                    ELSE p.raw_date
                END AS DateDT,
                CAST(COUNT(p.voter_reg) AS DOUBLE) AS votesOnDate
            FROM parsed p
            CROSS JOIN params
            GROUP BY p.county, p.raw_precinct,
                CASE
                    WHEN p.raw_date > params.max_allowed_date THEN params.max_allowed_date
                    ELSE p.raw_date
                END
            """,
            [self.lastUpdated[:10], self.electionDate, self.files],
        )

        # Step 1: Map absentee County Precinct codes/names to same-year shapefile precinct IDs
        if self.idOverridesFile:
            self.con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _ab_id_map AS
                SELECT
                    UPPER(TRIM(CAST(county AS VARCHAR))) AS county,
                    CAST(absenteePrecinct AS VARCHAR) AS absenteePrecinct,
                    UPPER(TRIM(CAST(precinct AS VARCHAR))) AS mapped_precinct
                FROM read_csv(?, header=true, all_varchar=true)
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY UPPER(TRIM(CAST(county AS VARCHAR))), CAST(absenteePrecinct AS VARCHAR)
                    ORDER BY 1
                ) = 1
                """,
                [self.idOverridesFile],
            )
            self.con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _ab_mapped AS
                SELECT
                    b.county,
                    UPPER(TRIM(COALESCE(m.mapped_precinct, b.raw_precinct))) AS precinct,
                    b.DateDT,
                    b.votesOnDate
                FROM _ab_base b
                LEFT JOIN _ab_id_map m
                  ON b.county = m.county
                 AND b.raw_precinct = m.absenteePrecinct
                """
            )
        else:
            self.con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _ab_mapped AS
                SELECT
                    county,
                    UPPER(TRIM(raw_precinct)) AS precinct,
                    DateDT,
                    votesOnDate
                FROM _ab_base
                """
            )

        # Step 2: Reallocate ballots from historical shapefile precincts to target shapefile precincts
        if self.crosswalkFile:
            self.con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _ab_crosswalk AS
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
                SELECT
                    m.county,
                    COALESCE(cw.target_precinct, m.precinct) AS precinct,
                    m.DateDT,
                    m.votesOnDate * COALESCE(cw.weight, 1.0) AS votesOnDate
                FROM _ab_mapped m
                LEFT JOIN _ab_crosswalk cw
                  ON m.county = cw.county
                 AND m.precinct = cw.source_precinct
                """
            )
        else:
            self.con.execute(f"CREATE OR REPLACE TEMP TABLE {table_name} AS SELECT * FROM _ab_mapped")

        self._cleansed_table = table_name

    def summarizeDataAtLevel(self, level: list[str]) -> list[dict[str, Any]]:
        if self._cleansed_table is None:
            self.cleanseBaseData()

        level_name = format_level_name(level)
        level_select = (", ".join(level) + ", ") if level else ""
        group_by = (", ".join([*level, "DateDT"]))
        partition_clause = f"PARTITION BY {', '.join(level)} " if level else ""
        order_by = (", ".join([*level, "DaysFromElection"]))

        rows = self.con.execute(
            f"""
            WITH agg AS (
                SELECT
                    {level_select}
                    DateDT,
                    CAST(ROUND(SUM(votesOnDate)) AS BIGINT) AS votesOnDate,
                    DATEDIFF('day', CAST(? AS DATE), DateDT) AS DaysFromElection
                FROM {self._cleansed_table}
                GROUP BY {group_by}
                HAVING CAST(ROUND(SUM(votesOnDate)) AS BIGINT) > 0
            )
            SELECT
                {level_select}
                DaysFromElection,
                strftime(DateDT, '%Y-%m-%d') AS DateDT,
                CAST(SUM(votesOnDate) OVER ({partition_clause}ORDER BY DaysFromElection) AS BIGINT) AS votesToDate,
                votesOnDate
            FROM agg
            ORDER BY {order_by}
            """,
            [self.electionDate],
        ).fetchall()

        n_level = len(level)
        grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            level_key = tuple(row[:n_level])
            days_from, date_str, votes_to_date, votes_on_date = row[n_level:]
            day_entry: dict[str, Any] = {
                "votesToDate": int(votes_to_date),
                "votesOnDate": int(votes_on_date),
            }
            if days_from is not None:
                day_entry["DaysFromElection"] = int(days_from)
            if date_str is not None:
                day_entry["DateDT"] = date_str
            grouped[level_key].append(day_entry)

        records: list[dict[str, Any]] = []
        for level_key, days in grouped.items():
            rec: dict[str, Any] = {}
            for col_name, col_val in zip(level, level_key, strict=True):
                if col_val is not None:
                    rec[col_name] = col_val
            rec["votesByDay"] = days
            rec["lastUpdated"] = self.lastUpdated
            records.append(rec)

        self.summaries[level_name] = records
        return records

    def summarizeData(self, gbLevels: list[list[str]]) -> None:
        for level in gbLevels:
            self.summarizeDataAtLevel(level)

    def exportSummaries(self, output_base: str = "./data/absenteeSummary") -> None:
        for summary_name, records in self.summaries.items():
            write_json_array(records, os.path.join(output_base, self.election, f"{summary_name}.json"))
