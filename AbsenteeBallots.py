# import findspark
# findspark.init()
import glob
import os
import pyspark.sql.functions as F
from pyspark.sql import Window

from datetime import datetime, timezone

class AbsenteeBallots:
    def __init__(self, spark, election, electionDate, files, idOverridesFile=False, lastUpdated=None, crosswalkFile=None):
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
        self.dfBase = spark.read.option("header", True).option(
            "inferSchema", False).csv(input_files)
        self.idOverridesFile = idOverridesFile
        self.crosswalkFile = crosswalkFile
        self.dfCleansedBaseData = None
        self.summaries = {}
        self.lastUpdated = lastUpdated or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        

    def cleanseBaseData(self):
        # change column names
        dfCleansed = self.dfBase.withColumnRenamed("County", "county").withColumnRenamed("County Precinct", "precinct")
        
        # Convert Ballot Return Date from string to actual date
        dfCleansed = dfCleansed.withColumn("DateDT", F.to_date("Ballot Return Date", "MM/dd/yyyy"))

        # Dates shouldn't be after yesterday (the day prior to the run date),
        # and should be no more than 15 days post the election date.
        maxPriorRunDate = F.date_sub(F.to_date(F.lit(self.lastUpdated)), 1)
        maxPostElectionDate = F.date_add(F.to_date(F.lit(self.electionDate)), 15)
        maxAllowedDate = F.least(maxPriorRunDate, maxPostElectionDate)

        dfCleansed = dfCleansed.withColumn(
            "Ballot Return Date",
            F.when(
                F.col("DateDT") > maxAllowedDate,
                F.date_format(maxAllowedDate, "MM/dd/yyyy")
            ).otherwise(F.col("Ballot Return Date"))
        )
        dfCleansed = dfCleansed.withColumn(
            "DateDT",
            F.when(F.col("DateDT") > maxAllowedDate, maxAllowedDate).otherwise(F.col("DateDT"))
        )

        # Only look at accepted ballots
        dfAccepted = dfCleansed.filter(dfCleansed["Ballot Status"] == "A")

        # Summarize the data from ballot level to precinct level for performance reasons
        dfVotesByDate = dfAccepted.groupby(["county", "precinct", "DateDT"]).agg(F.count("Voter Registration #").alias("votesOnDate"))

        # Cleansed Data
        cleansedData = dfVotesByDate.withColumn("county", F.upper(F.trim(dfVotesByDate["county"])))
        cleansedData = cleansedData.withColumn("county", F.when(F.col("county").startswith("BENHILL"),"BEN HILL").
                                                when(F.col("county").startswith("JEFFDAVIS"),"JEFF DAVIS").
                                                otherwise(F.col("county")))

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
            cleansedData = cleansedData.join(dfIDCorrections, ["county", "absenteePrecinct"], how='left')
            cleansedData = cleansedData.withColumn(
                "precinct",
                F.upper(F.trim(F.coalesce(F.col("mapped_precinct"), F.col("absenteePrecinct")))),
            ).drop("mapped_precinct")
        else:
            cleansedData = cleansedData.withColumn("precinct", F.upper(F.trim(cleansedData["precinct"])))

        # Step 2: Reallocate ballots from historical shapefile precincts to target shapefile precincts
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
                cleansedData["county"],
                F.coalesce(dfCrosswalk["target_precinct"], cleansedData["precinct"]).alias("precinct"),
                cleansedData["DateDT"],
                (cleansedData["votesOnDate"] * F.coalesce(dfCrosswalk["weight"], F.lit(1.0))).alias("votesOnDate"),
            )

        # Cache the value so we don't recompute it with every summary generated
        cleansedData = cleansedData.cache()

        # Set the base data property of the class
        self.dfCleansedBaseData = cleansedData

    def summarizeDataAtLevel(self, level):
        # Check if we have created the base data / if not set the properties
        if(self.dfCleansedBaseData is None) :
            self.cleanseBaseData()

        # get the name of the summary
        if len(level) > 0 : 
            levelName = "_".join(level).replace(" ","-").lower()
        else :
            levelName = "statewide"

        # Group by the summary level            
        dfVotesByDate = (
            self.dfCleansedBaseData.groupby(level + ["DateDT"])
            .agg(F.round(F.sum("votesOnDate")).cast("long").alias("votesOnDate"))
            .filter(F.col("votesOnDate") > 0)
        )
        # Add the days from the election
        dfVotesByDate = dfVotesByDate.withColumn(
            "DaysFromElection", F.datediff("DateDT", F.to_date(F.lit(self.electionDate))))
        
        # Calculate the votes to date (window functions for the win)
        dfTotalVotesToDateByDate = dfVotesByDate.withColumn("votesToDate", F.sum("votesOnDate").over(
            Window.partitionBy(level).orderBy(dfVotesByDate.DaysFromElection))).cache()

        # Create a summary level and then days as an array off that
        dfCollected = dfTotalVotesToDateByDate.groupBy(level).agg(F.collect_list(F.struct(
            'DaysFromElection', 'DateDT', 'votesToDate', 'votesOnDate')).alias("votesByDay"))
        dfCollected = dfCollected.withColumn("lastUpdated", F.lit(self.lastUpdated))

        # dfCollected.show(10)

        # Save the values
        self.summaries[levelName] = dfCollected

        return dfCollected

    def summarizeData(self, gbLevels):
        for level in gbLevels:
            self.summarizeDataAtLevel(level)
            
    def exportSummaries(self) : 
        for summary in list(self.summaries) :
            df = self.summaries[summary]
            # Really a bad pattern here, but it works for this scale data
            # Using fixed output names for now
            df.coalesce(1).select(F.to_json(F.struct(*df.columns)).alias("json"))\
                .groupBy(F.spark_partition_id())\
                .agg(F.collect_list("json").alias("json_list"))\
                .select(F.col("json_list").cast("string"))\
                .write.mode("overwrite").text("./data/absenteeSummary/"+self.election+"/"+summary+".json")