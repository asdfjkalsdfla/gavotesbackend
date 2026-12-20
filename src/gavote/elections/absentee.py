"""Absentee ballot PySpark summarization pipeline."""

from __future__ import annotations

import glob
import os
from datetime import UTC, datetime

import pyspark.sql.functions as F
from pyspark.sql import Window

from gavote.common.spark import (
    apply_precinct_crosswalk,
    export_summaries_as_json,
    format_level_name,
)


class AbsenteeBallots:
    def __init__(
        self,
        spark,
        election,
        electionDate,
        files,
        idOverridesFile=False,
        lastUpdated=None,
        crosswalkFile=None,
    ):
        self.spark = spark
        self.election = election
        self.electionDate = electionDate
        input_files = files
        if isinstance(files, str) and os.path.isdir(files):
            csv_files = sorted(glob.glob(os.path.join(files, "*.csv")))
            if len(csv_files) > 1:
                csv_files = [
                    f for f in csv_files if os.path.basename(f).upper() != "STATEWIDE.CSV"
                ]
            if csv_files:
                input_files = csv_files
        self.dfBase = spark.read.option("header", True).option("inferSchema", False).csv(input_files)
        self.idOverridesFile = idOverridesFile
        self.crosswalkFile = crosswalkFile
        self.dfCleansedBaseData = None
        self.summaries = {}
        self.lastUpdated = lastUpdated or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def cleanseBaseData(self):
        dfCleansed = self.dfBase.withColumnRenamed("County", "county").withColumnRenamed(
            "County Precinct", "precinct"
        )
        dfCleansed = dfCleansed.withColumn("DateDT", F.to_date("Ballot Return Date", "MM/dd/yyyy"))

        # Clamp dates to min(yesterday, electionDate + 15 days)
        maxPriorRunDate = F.date_sub(F.to_date(F.lit(self.lastUpdated)), 1)
        maxPostElectionDate = F.date_add(F.to_date(F.lit(self.electionDate)), 15)
        maxAllowedDate = F.least(maxPriorRunDate, maxPostElectionDate)

        dfCleansed = dfCleansed.withColumn(
            "Ballot Return Date",
            F.when(
                F.col("DateDT") > maxAllowedDate,
                F.date_format(maxAllowedDate, "MM/dd/yyyy"),
            ).otherwise(F.col("Ballot Return Date")),
        )
        dfCleansed = dfCleansed.withColumn(
            "DateDT",
            F.when(F.col("DateDT") > maxAllowedDate, maxAllowedDate).otherwise(F.col("DateDT")),
        )

        # Only look at accepted ballots
        dfAccepted = dfCleansed.filter(dfCleansed["Ballot Status"] == "A")

        # Summarize ballot rows to precinct/date level
        dfVotesByDate = dfAccepted.groupby(["county", "precinct", "DateDT"]).agg(
            F.count("Voter Registration #").alias("votesOnDate")
        )

        cleansedData = dfVotesByDate.withColumn("county", F.upper(F.trim(dfVotesByDate["county"])))
        cleansedData = cleansedData.withColumn(
            "county",
            F.when(F.col("county").startswith("BENHILL"), "BEN HILL")
            .when(F.col("county").startswith("JEFFDAVIS"), "JEFF DAVIS")
            .otherwise(F.col("county")),
        )

        # Step 1: Map absentee County Precinct codes/names to same-year shapefile precinct IDs
        if self.idOverridesFile:
            dfIDCorrections = (
                self.spark.read.option("header", True)
                .option("inferSchema", False)
                .csv(self.idOverridesFile)
                .select(
                    F.upper(F.trim(F.col("county"))).alias("county"),
                    F.col("absenteePrecinct"),
                    F.upper(F.trim(F.col("precinct"))).alias("mapped_precinct"),
                )
                .dropDuplicates(["county", "absenteePrecinct"])
            )
            cleansedData = cleansedData.withColumnRenamed("precinct", "absenteePrecinct")
            cleansedData = cleansedData.join(dfIDCorrections, ["county", "absenteePrecinct"], how="left")
            cleansedData = cleansedData.withColumn(
                "precinct",
                F.upper(F.trim(F.coalesce(F.col("mapped_precinct"), F.col("absenteePrecinct")))),
            ).drop("mapped_precinct")
        else:
            cleansedData = cleansedData.withColumn(
                "precinct", F.upper(F.trim(cleansedData["precinct"]))
            )

        # Step 2: Reallocate ballots from historical shapefile precincts to target shapefile precincts
        if self.crosswalkFile:
            cleansedData = apply_precinct_crosswalk(
                self.spark,
                cleansedData,
                self.crosswalkFile,
                keep_cols=["county", "DateDT"],
                weighted_cols=["votesOnDate"],
            )

        self.dfCleansedBaseData = cleansedData.cache()

    def summarizeDataAtLevel(self, level):
        if self.dfCleansedBaseData is None:
            self.cleanseBaseData()

        levelName = format_level_name(level)

        dfVotesByDate = (
            self.dfCleansedBaseData.groupby(level + ["DateDT"])
            .agg(F.round(F.sum("votesOnDate")).cast("long").alias("votesOnDate"))
            .filter(F.col("votesOnDate") > 0)
        )
        dfVotesByDate = dfVotesByDate.withColumn(
            "DaysFromElection", F.datediff("DateDT", F.to_date(F.lit(self.electionDate)))
        )

        dfTotalVotesToDateByDate = dfVotesByDate.withColumn(
            "votesToDate",
            F.sum("votesOnDate").over(
                Window.partitionBy(level).orderBy(dfVotesByDate.DaysFromElection)
            ),
        ).cache()

        dfCollected = dfTotalVotesToDateByDate.groupBy(level).agg(
            F.collect_list(
                F.struct("DaysFromElection", "DateDT", "votesToDate", "votesOnDate")
            ).alias("votesByDay")
        )
        dfCollected = dfCollected.withColumn("lastUpdated", F.lit(self.lastUpdated))
        self.summaries[levelName] = dfCollected

        return dfCollected

    def summarizeData(self, gbLevels):
        for level in gbLevels:
            self.summarizeDataAtLevel(level)

    def exportSummaries(self, output_base: str = "./data/absenteeSummary"):
        export_summaries_as_json(self.summaries, f"{output_base}/{self.election}")
