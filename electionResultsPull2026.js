#!/usr/bin/env node
const { ArgumentParser } = require("argparse");
const fs = require("fs");
const path = require("path");

const DEFAULT_RACES = [
  "US Senate",
  "Governor",
  "President of the United States",
  "President",
];

const normalizeMode = (modeOriginal) => {
  return modeOriginal
    .replace("Absentee by Mail", "Absentee by Mail Votes")
    .replace("Advanced Voting", "Advance Voting Votes")
    .replace("Advance Voting", "Advance Voting Votes")
    .replace("Election Day", "Election Day Votes")
    .replace("Provisional", "Provisional Votes");
};

const normalizeParty = (partyOriginal, candidateName) => {
  const upper = (partyOriginal || "").trim().toUpperCase();
  if (upper === "REP" || upper === "REPUBLICAN") return "republican";
  if (upper === "DEM" || upper === "DEMOCRATIC") return "democratic";

  if (candidateName.includes("(Dem)") || candidateName.includes("Dem")) {
    return "democratic";
  }
  if (candidateName.includes("(Rep)") || candidateName.includes("Rep")) {
    return "republican";
  }
  return "other";
};

const escapeCsvField = (value) => {
  return String(value ?? "").replace(/"/g, '""');
};

const processExportFile = (inFile, outFile, racesFilter) => {
  const raw = fs.readFileSync(inFile, "utf8");
  const data = JSON.parse(raw);

  // Build map of canonical statewide contest names and candidate metadata by contest ID
  const canonicalContestNames = new Map();
  const canonicalCandidateParties = new Map();
  if (data.results && Array.isArray(data.results.ballotItems)) {
    data.results.ballotItems.forEach((item) => {
      const cleanName = item.name
        .split("/")[0]
        .replace("Special Election", "Special")
        .trim();
      canonicalContestNames.set(item.id, cleanName);
      if (Array.isArray(item.ballotOptions)) {
        item.ballotOptions.forEach((opt) => {
          if (opt.politicalParty) {
            canonicalCandidateParties.set(
              `${item.id}|${opt.id}`,
              opt.politicalParty
            );
          }
        });
      }
    });
  }

  fs.mkdirSync(path.dirname(outFile), { recursive: true });
  const resultFileWriter = fs.createWriteStream(outFile);
  resultFileWriter.write("race,county,precinct,candidate,party,mode,votes\n");

  const localResults = data.localResults || [];
  let rowsWritten = 0;

  localResults.forEach((countyObj) => {
    const county = countyObj.name.replace(/\s+County$/i, "").trim();
    const ballotItems = countyObj.ballotItems || [];

    ballotItems.forEach((contest) => {
      const contestName =
        canonicalContestNames.get(contest.id) ||
        contest.name
          .split("/")[0]
          .replace("Special Election", "Special")
          .trim();

      if (
        racesFilter &&
        racesFilter.length > 0 &&
        !racesFilter.some(
          (r) => contestName === r || contestName.startsWith(r)
        )
      ) {
        return;
      }

      const ballotOptions = contest.ballotOptions || [];
      ballotOptions.forEach((ballotOption) => {
        const candidate = ballotOption.name;
        const partyRaw =
          ballotOption.politicalParty ||
          canonicalCandidateParties.get(`${contest.id}|${ballotOption.id}`) ||
          "";
        const party = normalizeParty(partyRaw, candidate);

        const precinctResults = ballotOption.precinctResults || [];
        precinctResults.forEach((precinct) => {
          const precinctName = precinct.name;
          const resultByMode = precinct.groupResults || [];

          let totalVotesByMode = 0;
          resultByMode.forEach((result) => {
            const mode = normalizeMode(result.groupName);
            const votes = result.voteCount || 0;
            totalVotesByMode += votes;
            if (votes > 0) {
              resultFileWriter.write(
                `"${escapeCsvField(contestName)}","${escapeCsvField(
                  county
                )}","${escapeCsvField(precinctName)}","${escapeCsvField(
                  candidate
                )}","${escapeCsvField(party)}","${escapeCsvField(
                  mode
                )}",${votes}\n`
              );
              rowsWritten++;
            }
          });

          if (totalVotesByMode === 0) {
            const votes = precinct.voteCount || 0;
            const mode = "Unknown";
            if (votes > 0) {
              resultFileWriter.write(
                `"${escapeCsvField(contestName)}","${escapeCsvField(
                  county
                )}","${escapeCsvField(precinctName)}","${escapeCsvField(
                  candidate
                )}","${escapeCsvField(party)}","${mode}",${votes}\n`
              );
              rowsWritten++;
            }
          }
        });
      });
    });
  });

  resultFileWriter.end();
  console.log(`Wrote ${rowsWritten} rows to ${outFile}`);
};

const cliParser = new ArgumentParser({
  description: "Process GA SOS Election Results JSON export into CSV format",
});
cliParser.add_argument("inputFile", {
  nargs: "?",
  type: "str",
  help: "Path to the SOS export JSON file",
});
cliParser.add_argument("-i", "--inFile", {
  type: "str",
  help: "Path to the SOS export JSON file",
});
cliParser.add_argument("-r", "--races", {
  metavar: "N",
  nargs: "+",
  help: "The list of races to pull (defaults to US Senate, Governor, President)",
});
cliParser.add_argument("-a", "--allRaces", {
  action: "store_true",
  help: "Include all contests in the output CSV",
});
cliParser.add_argument("-o", "--outFile", {
  type: "str",
  help: "The output CSV file (defaults to same directory and basename as input JSON)",
});

const args = cliParser.parse_args();
const inFile =
  args.inFile ||
  args.inputFile ||
  "./data/electionResults/export-11032026GeneralAndSpecialElection.json";

const outFile = args.outFile
  ? args.outFile
  : path.join(
    path.dirname(inFile),
    `${path.basename(inFile, path.extname(inFile))}.csv`
  );

const racesFilter = args.allRaces ? null : args.races || DEFAULT_RACES;

processExportFile(inFile, outFile, racesFilter);

