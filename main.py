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
        help="Only run election results summarization for these election names (skips absentee unless --absentee-elections is also specified)",
    )
    parser.add_argument(
        "--absentee-elections",
        nargs="+",
        help="Only run absentee ballot summarization for these election names",
    )
    parser.add_argument(
        "--skip-absentee",
        action="store_true",
        help="Skip absentee download and summarization",
    )
    args = parser.parse_args()
    targeted = bool(args.elections or args.absentee_elections)

    spark = SparkSession.builder.master(
        "local").appName("GAVotesVisual").getOrCreate()

    gbLevels = [["county", "precinct"], ['county'], []]

    with open('elections.json') as f:
        elections = json.load(f)

    for election in elections:
        run_absentee = (
            (args.absentee_elections and election["name"] in args.absentee_elections)
            or (not targeted and not args.skip_absentee and election["absenteeSummarize"])
        )
        run_results = (
            (args.elections and election["name"] in args.elections)
            or (not targeted and election["resultsSummarize"])
        )

        if (not targeted and not args.skip_absentee and election["absenteeDownload"]):
            process = Popen('./absenteeDataDownload.sh %s %s' % (str(
                election["absenteeElectionNumber"]), str(election["absenteeFileDir"])), shell=True)
            process.wait()
        if run_absentee:
            print(f"Summarizing absentee ballots: {election['name']}")
            idOverrides = election.get("absenteeFilesIDMap") or False
            abs = AbsenteeBallots(
                spark,
                election["name"],
                election["date"],
                election["absenteeFiles"],
                idOverridesFile=idOverrides,
                crosswalkFile=election.get("absenteeCrosswalkFile"),
            )
            abs.summarizeData(gbLevels)
            abs.exportSummaries()
        if (not targeted and election["resultsDownload"]):
            processResultDownload = Popen('./electionResultsPull.js -e %s -o %s' % (str(
                election["resultsClarityID"]), str(election["resultsDownloadFile"])), shell=True)
            processResultDownload.wait()
        if run_results:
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
