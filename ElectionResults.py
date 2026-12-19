# import findspark
# findspark.init()
from pyspark.sql import Window
import pyspark.sql.functions as F


from datetime import datetime, timezone

class ElectionResults:
    def __init__(self, spark, election, electionDate, files, fileMapNamesToIDs, lastUpdated=None, crosswalkFile=None):
        self.spark = spark
        self.election = election
        self.electionDate = electionDate
        self.dfBase = spark.read.option("header", True).option(
            "inferSchema", True).csv(files)
        self.fileMapNamesToIDs = fileMapNamesToIDs
        self.crosswalkFile = crosswalkFile
        self.dfCleansedBaseData = None
        self.summaries = {}
        self.lastUpdated = lastUpdated or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def cleanseBaseData(self):
        # Make sure we always have all parties
        data = [("fake", "fakeCounty", "fakePrecinct", "fakeCandidate", "other", "fakeMode", 0)]
        columns = ["race", "county", "precinct", "candidate", "party", "mode", "votes"]
        df = self.spark.createDataFrame(data=data, schema=columns)
        # Set the base data property of the class
        cleansedData = self.dfBase.unionByName(df, allowMissingColumns=True)
        cleansedData = cleansedData.filter(~(F.col("candidate") == "Under/Over Votes"))
        cleansedData = cleansedData.groupBy(['race', 'county', 'precinct', 'mode']).pivot("party").sum("votes")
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
        cleansedData = cleansedData.join(dfMapCorrections, ["county", "electionResultsPrecinctName"], how='left')

        # Step 2: Reallocate votes from historical shapefile precincts to target shapefile precincts
        if self.crosswalkFile:
            dfCrosswalk = (
                self.spark.read.option("header", True)
                .option("inferSchema", True)
                .csv(self.crosswalkFile)
                .select(
                    F.upper(F.trim(F.col("county"))).alias("county"),
                    F.upper(F.trim(F.col("source_precinct"))).alias("source_precinct"),
                    F.upper(F.trim(F.col("target_precinct"))).alias("target_precinct"),
                    F.col("weight").cast("double").alias("weight"),
                )
            )
            cleansedData = cleansedData.join(
                dfCrosswalk,
                (cleansedData["county"] == dfCrosswalk["county"])
                & (cleansedData["precinct"] == dfCrosswalk["source_precinct"]),
                how="left",
            ).select(
                cleansedData["race"],
                cleansedData["county"],
                cleansedData["electionResultsPrecinctName"],
                cleansedData["mode"],
                F.coalesce(dfCrosswalk["target_precinct"], cleansedData["precinct"]).alias("precinct"),
                (cleansedData["democratic"] * F.coalesce(dfCrosswalk["weight"], F.lit(1.0))).alias("democratic"),
                (cleansedData["republican"] * F.coalesce(dfCrosswalk["weight"], F.lit(1.0))).alias("republican"),
                (cleansedData["other"] * F.coalesce(dfCrosswalk["weight"], F.lit(1.0))).alias("other"),
            )

        # Cache the value so we don't recompute it with every summary generated
        cleansedData = cleansedData.cache()

        self.dfCleansedBaseData = cleansedData

    def summarizeDataAtLevel(self, level):
        # Check if we have created the base data / if not set the properties
        if (self.dfCleansedBaseData is None):
            self.cleanseBaseData()

        # get the name of the summary
        if len(level) > 0:
            levelName = "_".join(level).replace(" ", "-").lower()
        else:
            levelName = "statewide"

        dfElectionSummarizedByMode = self.dfCleansedBaseData.groupby(['race'] + level + ['mode']).agg(
            F.round(F.sum("democratic")).cast("long").alias("democratic"),
            F.round(F.sum("republican")).cast("long").alias("republican"),
            F.round(F.sum("other")).cast("long").alias("other"),
        )
        dfElectionCollected = dfElectionSummarizedByMode.groupBy(['race'] + level).agg(F.collect_list(F.struct(
            'mode', "democratic", "republican", "other")).alias("resultsByMode"))
        dfElectionSummarized = dfElectionSummarizedByMode.groupby(['race'] + level).agg(
            F.sum("democratic").alias("democratic"),
            F.sum("republican").alias("republican"),
            F.sum("other").alias("other"),
        )

        dfElectionSummarized = dfElectionSummarized.join(dfElectionCollected, ['race']+level)
        
        dfElectionSummarized = dfElectionSummarized.groupBy(level).agg(F.collect_list(F.struct("race","democratic","republican","other","resultsByMode")).alias("races"))
        dfElectionSummarized = dfElectionSummarized.withColumn("lastUpdated", F.lit(self.lastUpdated))
        # Save the values
        self.summaries[levelName] = dfElectionSummarized

        return dfElectionCollected

    def summarizeData(self, gbLevels):
        for level in gbLevels:
            self.summarizeDataAtLevel(level)

    def exportSummaries(self):

        for summary in list(self.summaries):
            df = self.summaries[summary]
            print(summary)
            # Really a bad pattern here, but it works for this scale data
            # Using fixed output names for now
            df.coalesce(1).select(F.to_json(F.struct(*df.columns)).alias("json"))\
                .groupBy(F.spark_partition_id())\
                .agg(F.collect_list("json").alias("json_list"))\
                .select(F.col("json_list").cast("string"))\
                .write.mode("overwrite").text("./data/electionResultsSummary/"+self.election+"/"+summary+".json")
