"""Election results PySpark summarization pipeline."""

from __future__ import annotations

from datetime import UTC, datetime

import pyspark.sql.functions as F

from gavote.common.spark import (
    apply_precinct_crosswalk,
    export_summaries_as_json,
    format_level_name,
)


class ElectionResults:
    def __init__(
        self,
        spark,
        election,
        electionDate,
        files,
        fileMapNamesToIDs,
        lastUpdated=None,
        crosswalkFile=None,
    ):
        self.spark = spark
        self.election = election
        self.electionDate = electionDate
        self.dfBase = spark.read.option("header", True).option("inferSchema", True).csv(files)
        self.fileMapNamesToIDs = fileMapNamesToIDs
        self.crosswalkFile = crosswalkFile
        self.dfCleansedBaseData = None
        self.summaries = {}
        self.lastUpdated = lastUpdated or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def cleanseBaseData(self):
        # Ensure all party columns always exist after pivoting
        data = [("fake", "fakeCounty", "fakePrecinct", "fakeCandidate", "other", "fakeMode", 0)]
        columns = ["race", "county", "precinct", "candidate", "party", "mode", "votes"]
        df = self.spark.createDataFrame(data=data, schema=columns)

        cleansedData = self.dfBase.unionByName(df, allowMissingColumns=True)
        cleansedData = cleansedData.filter(~(F.col("candidate") == "Under/Over Votes"))
        cleansedData = (
            cleansedData.groupBy(["race", "county", "precinct", "mode"])
            .pivot("party")
            .sum("votes")
        )
        cleansedData = cleansedData.withColumn("county", F.upper(F.trim(cleansedData["county"])))
        cleansedData = cleansedData.withColumnRenamed("precinct", "electionResultsPrecinctName")

        # Step 1: Map election result precinct names to same-year shapefile precinct IDs
        dfMapCorrections = (
            self.spark.read.option("header", True)
            .option("inferSchema", False)
            .csv(self.fileMapNamesToIDs)
            .select(
                F.upper(F.trim(F.col("county"))).alias("county"),
                F.col("electionResultsPrecinctName"),
                F.upper(F.trim(F.col("precinct"))).alias("precinct"),
            )
            .dropDuplicates(["county", "electionResultsPrecinctName"])
        )
        cleansedData = cleansedData.join(
            dfMapCorrections, ["county", "electionResultsPrecinctName"], how="left"
        )

        # Step 2: Reallocate votes from historical shapefile precincts to target shapefile precincts
        if self.crosswalkFile:
            cleansedData = apply_precinct_crosswalk(
                self.spark,
                cleansedData,
                self.crosswalkFile,
                keep_cols=["race", "county", "electionResultsPrecinctName", "mode"],
                weighted_cols=["democratic", "republican", "other"],
            )

        self.dfCleansedBaseData = cleansedData.cache()

    def summarizeDataAtLevel(self, level):
        if self.dfCleansedBaseData is None:
            self.cleanseBaseData()

        levelName = format_level_name(level)

        dfElectionSummarizedByMode = self.dfCleansedBaseData.groupby(["race"] + level + ["mode"]).agg(
            F.round(F.sum("democratic")).cast("long").alias("democratic"),
            F.round(F.sum("republican")).cast("long").alias("republican"),
            F.round(F.sum("other")).cast("long").alias("other"),
        )
        dfElectionCollected = dfElectionSummarizedByMode.groupBy(["race"] + level).agg(
            F.collect_list(F.struct("mode", "democratic", "republican", "other")).alias(
                "resultsByMode"
            )
        )
        dfElectionSummarized = dfElectionSummarizedByMode.groupby(["race"] + level).agg(
            F.sum("democratic").alias("democratic"),
            F.sum("republican").alias("republican"),
            F.sum("other").alias("other"),
        )

        dfElectionSummarized = dfElectionSummarized.join(dfElectionCollected, ["race"] + level)
        dfElectionSummarized = dfElectionSummarized.groupBy(level).agg(
            F.collect_list(
                F.struct("race", "democratic", "republican", "other", "resultsByMode")
            ).alias("races")
        )
        dfElectionSummarized = dfElectionSummarized.withColumn("lastUpdated", F.lit(self.lastUpdated))
        self.summaries[levelName] = dfElectionSummarized

        return dfElectionCollected

    def summarizeData(self, gbLevels):
        for level in gbLevels:
            self.summarizeDataAtLevel(level)

    def exportSummaries(self, output_base: str = "./data/electionResultsSummary"):
        export_summaries_as_json(self.summaries, f"{output_base}/{self.election}")
