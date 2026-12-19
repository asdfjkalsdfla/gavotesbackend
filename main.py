#!/usr/bin/env python3
import argparse
from ElectionResults import ElectionResults
from subprocess import Popen
from AbsenteeBallots import AbsenteeBallots
# import findspark
# findspark.init()
from pyspark.sql import SparkSession
import json



def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--elections",
        nargs="+",
        help="Only run election results summarization for these election names (skips absentee unless not specified)",
    )
    parser.add_argument(
        "--skip-absentee",
        action="store_true",
        help="Skip absentee download and summarization",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.master(
        "local").appName("GAVotesVisual").getOrCreate()

    gbLevels = [["county", "precinct"], ['county'], []]

    with open('elections.json') as f:
        elections = json.load(f)

    for election in elections:
        if args.elections and election["name"] not in args.elections:
            continue

        if (not args.skip_absentee and not args.elections and election["absenteeDownload"]):
            process = Popen('./absenteeDataDownload.sh %s %s' % (str(
                election["absenteeElectionNumber"]), str(election["absenteeFileDir"])), shell=True)
            process.wait()
        if (not args.skip_absentee and not args.elections and election["absenteeSummarize"]):
            idOverrides=False
            if "absenteeFilesIDMap" in election:
                idOverrides=election["absenteeFilesIDMap"]
            abs = AbsenteeBallots(
                spark, election["name"], election["date"], election["absenteeFiles"], idOverridesFile=idOverrides)
            abs.summarizeData(gbLevels)
            abs.exportSummaries()
        if (not args.elections and election["resultsDownload"]):
            processResultDownload = Popen('./electionResultsPull.js -e %s -o %s' % (str(
                election["resultsClarityID"]), str(election["resultsDownloadFile"])), shell=True)
            processResultDownload.wait()
        if (args.elections or election["resultsSummarize"]):
            print(f"Summarizing election results: {election['name']}")
            results = ElectionResults(
                spark,
                election["name"],
                election["date"],
                election["resultsDownloadFile"],
                election["resultsPrecinctNameToMapFile"],
                crosswalkFile=election.get("resultsCrosswalkFile"),
            )
            results.summarizeData(gbLevels)
            results.exportSummaries()

if __name__ == "__main__":
    main()
