#!/usr/bin/env node
/**
 * Unified election results puller/converter supporting three GA result sources:
 *   - sos-export: Local GA SOS JSON export file (2026+ format)
 *   - sos-api:    GA SOS public JSON API (2024 format)
 *   - clarity:    Legacy Clarity ENR XML/JSON endpoints (2016–2022 format)
 */
const { ArgumentParser } = require("argparse");
const fs = require("fs");
const path = require("path");
const AdmZip = require("adm-zip");
const xml2js = require("xml2js");

const {
  DEFAULT_RACES,
  candidateNameToParty,
  extractSosExportRows,
  formatCsvRow,
  normalizeMode,
  normalizeParty,
} = require("./lib/normalizeResults");

const CLARITY_FETCH_OPTIONS = {
  headers: {
    "User-Agent":
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:107.0) Gecko/20100101 Firefox/107.0",
    Accept: "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate,",
    Referer: "https://results.enr.clarityelections.com/GA/116564/web.307039/",
  },
  method: "GET",
};

const xmlParser = new xml2js.Parser();
const parseXml = (xml) =>
  new Promise((resolve, reject) => {
    xmlParser.parseString(xml, (err, result) => {
      if (err) reject(err);
      else resolve(result);
    });
  });

const openCsvWriter = (outFile) => {
  fs.mkdirSync(path.dirname(outFile), { recursive: true });
  const writer = fs.createWriteStream(outFile);
  writer.write("race,county,precinct,candidate,party,mode,votes\n");
  return writer;
};

// ---------------------------------------------------------------------------
// Adapter 1: GA SOS JSON Export (2026+)
// ---------------------------------------------------------------------------
const runSosExport = (inFile, outFile, racesFilter) => {
  const data = JSON.parse(fs.readFileSync(inFile, "utf8"));
  const rows = extractSosExportRows(data, racesFilter);
  const writer = openCsvWriter(outFile);
  rows.forEach((row) => writer.write(formatCsvRow(row)));
  writer.end();
  console.log(`Wrote ${rows.length} rows to ${outFile}`);
};

// ---------------------------------------------------------------------------
// Adapter 2: GA SOS Public API (2024)
// ---------------------------------------------------------------------------
const runSosApi = async (electionID, state, racesFilter, outFile) => {
  const writer = openCsvWriter(outFile);
  const racesList = Array.isArray(racesFilter) ? racesFilter : [racesFilter];

  const esRequest = await fetch(
    `https://results.sos.ga.gov/results/public/api/jurisdictions/${state}/${electionID}`
  );
  if (!esRequest.ok) {
    throw new Error(`Failed to get summary file: ${esRequest.status}`);
  }

  const esData = await esRequest.json();
  const counties = esData.childLocalities || [];

  await Promise.all(
    counties.map(async (countyObj) => {
      const countySlug = countyObj.shortName;
      const county = countyObj.name[0].text.replace(" County", "");

      const itemsRes = await fetch(
        `https://results.sos.ga.gov/results/public/api/elections/${countySlug}/${electionID}/ballot-items`
      );
      if (!itemsRes.ok) {
        console.error(`Failed to get county ballot-items for ${county}`);
        return;
      }
      const ballotItems = (await itemsRes.json()).data || [];

      for (const raceFilter of racesList) {
        const matched = ballotItems
          .filter((contest) => contest.name[0].text.includes(raceFilter))
          .slice(0, 1);

        for (const contest of matched) {
          const contestRes = await fetch(
            `https://results.sos.ga.gov/results/public/api/elections/${countySlug}/${electionID}/ballot-items/${contest.id}`
          );
          if (!contestRes.ok) {
            console.error(`Failed to get results for ${county}/${contest.id}`);
            continue;
          }
          const contestData = await contestRes.json();
          const precinctResults = contestData.breakdownResults || [];

          precinctResults.forEach((precinct) => {
            const precinctId = precinct.precinct.name[0].text;
            (precinct.ballotOptions || []).forEach((ballotOption) => {
              const candidate = ballotOption.name[0].text;
              const partyRaw = ballotOption.party?.name?.[0]?.text || "";
              const party = normalizeParty(partyRaw, candidate);
              const resultByMode = ballotOption.groupResults || [];

              let totalVotesByMode = 0;
              resultByMode.forEach((result) => {
                const mode = normalizeMode(result.groupName[0].text);
                const votes = result.voteCount || 0;
                totalVotesByMode += votes;
                if (votes > 0) {
                  writer.write(
                    formatCsvRow({
                      race: raceFilter,
                      county,
                      precinct: precinctId,
                      candidate,
                      party,
                      mode,
                      votes,
                    })
                  );
                }
              });

              if (totalVotesByMode === 0 && (ballotOption.voteCount || 0) > 0) {
                writer.write(
                  formatCsvRow({
                    race: raceFilter,
                    county,
                    precinct: precinctId,
                    candidate,
                    party,
                    mode: "Unknown",
                    votes: ballotOption.voteCount,
                  })
                );
              }
            });
          });
        }
      }
    })
  );

  writer.end();
};

// ---------------------------------------------------------------------------
// Adapter 3: Legacy Clarity ENR (2016–2022)
// ---------------------------------------------------------------------------
const runClarity = async (electionID, state, outFile) => {
  const writer = openCsvWriter(outFile);

  const isTargetContest = (name) =>
    name.includes("US Senate") ||
    name.includes("President of the United States") ||
    name.includes("Governor");

  const parsePrecinctXml = async (fileXML) => {
    const file = await parseXml(fileXML);
    const county = file.ElectionResult.Region[0];

    file.ElectionResult.Contest.filter((contest) =>
      isTargetContest(contest["$"].text)
    ).forEach((contest) => {
      if (!contest.Choice) {
        console.log(`ERROR: Did not find candidates in ${county}`);
        return;
      }
      const contestName = contest["$"].text
        .split("/")[0]
        .replace("Special Election", "Special");

      contest.Choice.forEach((candidateObject) => {
        const candidate = candidateObject["$"].text;
        const party = candidateNameToParty(candidate);
        if (!candidateObject.VoteType) return;
        candidateObject.VoteType.forEach((voterTypeObject) => {
          const mode = normalizeMode(voterTypeObject["$"].name);
          voterTypeObject.Precinct.forEach((precinctObject) => {
            const votes = Number(precinctObject["$"].votes);
            if (votes > 0) {
              writer.write(
                formatCsvRow({
                  race: contestName,
                  county,
                  precinct: precinctObject["$"].name,
                  candidate,
                  party,
                  mode,
                  votes,
                })
              );
            }
          });
        });
      });

      if (contest.VoteType) {
        contest.VoteType.forEach((underOverVotesObject) => {
          underOverVotesObject.Precinct.forEach((precinctObject) => {
            const votes = Number(precinctObject["$"].votes);
            if (votes > 0) {
              writer.write(
                formatCsvRow({
                  race: contestName,
                  county,
                  precinct: precinctObject["$"].name,
                  candidate: "Under/Over Votes",
                  party: "other",
                  mode: "Absentee by Mail Votes",
                  votes,
                })
              );
            }
          });
        });
      }
    });
  };

  const getServiceResultsForCounty = async (county, countyElectionID, version) => {
    const responseSummary = await fetch(
      `https://results.enr.clarityelections.com/${state}/${county}/${countyElectionID}/${version}/json/en/summary.json`,
      CLARITY_FETCH_OPTIONS
    );
    if (!responseSummary.ok) throw new Error(responseSummary.statusText);
    const summary = await responseSummary.json();
    const contestMap = new Map();
    summary.forEach((contest) => {
      if (isTargetContest(contest.C)) {
        contest.C = contest.C.split("/")[0].replace("Special Election", "Special");
        contestMap.set(contest.K, contest);
      }
    });

    const modes = [
      "Provisional Votes",
      "Election Day Votes",
      "Absentee by Mail Votes",
      "Advanced Voting Votes",
    ];
    await Promise.all(
      modes.map(async (modeOriginal) => {
        let mode = modeOriginal;
        if (mode === "Advanced Voting Votes" && countyElectionID === 114929) {
          mode = "Advance Voting Votes";
        }
        const url = `https://results.enr.clarityelections.com/${state}/${county}/${countyElectionID}/${version}/json/${mode.replace(
          /\s/g,
          "_"
        )}.json`;
        const responseByMode = await fetch(url, CLARITY_FETCH_OPTIONS);
        if (!responseByMode.ok) {
          console.log(`Failed to load ${url}`);
          return;
        }
        const resultsByMode = await responseByMode.json();
        resultsByMode.Contests.forEach((precinct) => {
          const countyPrecinct = precinct.A;
          if (countyPrecinct === "-1") return;
          const contestIDMap = precinct.C;
          precinct.V.forEach((contestResults, index) => {
            const contestInfo = contestMap.get(contestIDMap[index]);
            if (!contestInfo) return;
            contestResults.forEach((votes, candidateIndex) => {
              if (votes > 0) {
                const candidate = contestInfo.CH[candidateIndex];
                writer.write(
                  formatCsvRow({
                    race: contestInfo.C,
                    county,
                    precinct: countyPrecinct,
                    candidate,
                    party: candidateNameToParty(candidate),
                    mode: normalizeMode(mode),
                    votes,
                  })
                );
              }
            });
          });
        });
      })
    );
  };

  const fetchCounty = async (county, countyElectionID, version) => {
    const verRes = await fetch(
      `https://results.enr.clarityelections.com/${state}/${county}/${countyElectionID}/current_ver.txt`,
      CLARITY_FETCH_OPTIONS
    );
    const versionLatest = await verRes.text();
    const fileURL = `https://results.enr.clarityelections.com/${state}/${county}/${countyElectionID}/${versionLatest}/reports/detailxml.zip`;
    try {
      const dataRes = await fetch(fileURL, CLARITY_FETCH_OPTIONS);
      if (!dataRes.ok) {
        await getServiceResultsForCounty(county, countyElectionID, version);
        return;
      }
      const buffer = Buffer.from(await dataRes.arrayBuffer());
      const zip = new AdmZip(buffer);
      for (const file of zip.getEntries()) {
        if (file.entryName.match(/detail\.xml/)) {
          await parsePrecinctXml(zip.readAsText(file));
        }
      }
    } catch (ex) {
      console.error(ex);
    }
  };

  const versionReq = await fetch(
    `https://results.enr.clarityelections.com/${state}/${electionID}/current_ver.txt`,
    CLARITY_FETCH_OPTIONS
  );
  const version = await versionReq.text();
  const esReq = await fetch(
    `https://results.enr.clarityelections.com/${state}/${electionID}/${version}/json/en/electionsettings.json`,
    CLARITY_FETCH_OPTIONS
  );

  if (esReq.ok) {
    const esData = await esReq.json();
    const counties = esData.settings.electiondetails.participatingcounties;
    await Promise.all(
      counties.map((county) => {
        const [cName, cId, cVer] = county.split("|");
        return fetchCounty(cName, cId, cVer);
      })
    );
  } else {
    const detailsReq = await fetch(
      `https://results.enr.clarityelections.com/${state}/${electionID}/${version}/json/details.json`,
      CLARITY_FETCH_OPTIONS
    );
    const details = await detailsReq.json();
    await Promise.all(
      details.Contests[0].Eid.map(async (countyElectionID, index) => {
        const county = details.Contests[0].P[index].replace(" ", "_");
        const vReq = await fetch(
          `https://results.enr.clarityelections.com/${state}/${county}/${countyElectionID}/current_ver.txt`,
          CLARITY_FETCH_OPTIONS
        );
        const vCounty = await vReq.text();
        return fetchCounty(county, countyElectionID, vCounty);
      })
    );
  }

  writer.end();
};

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------
const main = async () => {
  const parser = new ArgumentParser({
    description: "Pull or convert Georgia election results into standardized CSV format",
  });
  parser.add_argument("--source", {
    choices: ["sos-export", "sos-api", "clarity"],
    default: "sos-export",
    help: "Data source adapter (default: sos-export)",
  });
  parser.add_argument("-i", "--inFile", {
    type: "str",
    help: "Input JSON file (for --source sos-export)",
  });
  parser.add_argument("-e", "--election", {
    type: "str",
    help: "Election ID or short code (for --source clarity or sos-api)",
  });
  parser.add_argument("-s", "--state", {
    type: "str",
    help: "State name/code (defaults: 'GA' for clarity, 'Georgia' for sos-api)",
  });
  parser.add_argument("-r", "--races", {
    metavar: "RACE",
    nargs: "+",
    help: "List of races to pull (defaults to US Senate, Governor, President)",
  });
  parser.add_argument("-a", "--allRaces", {
    action: "store_true",
    help: "Include all contests (for --source sos-export)",
  });
  parser.add_argument("-o", "--outFile", {
    type: "str",
    help: "Output CSV path",
  });

  const args = parser.parse_args();

  if (args.source === "sos-export") {
    const inFile =
      args.inFile ||
      "./data/electionResults/export-11032026GeneralAndSpecialElection.json";
    const outFile =
      args.outFile ||
      path.join(
        path.dirname(inFile),
        `${path.basename(inFile, path.extname(inFile))}.csv`
      );
    const racesFilter = args.allRaces ? null : args.races || DEFAULT_RACES;
    runSosExport(inFile, outFile, racesFilter);
  } else if (args.source === "sos-api") {
    if (!args.election) {
      throw new Error("--election is required for --source sos-api");
    }
    const state = args.state || "Georgia";
    const outFile =
      args.outFile || `electionResults_${state}_${args.election}.csv`;
    const racesFilter = args.races || DEFAULT_RACES;
    await runSosApi(args.election, state, racesFilter, outFile);
  } else if (args.source === "clarity") {
    if (!args.election) {
      throw new Error("--election is required for --source clarity");
    }
    const state = args.state || "GA";
    const outFile =
      args.outFile || `electionResults_${state}_${args.election}.csv`;
    await runClarity(args.election, state, outFile);
  }
};

if (require.main === module) {
  main().catch((err) => {
    console.error("Error:", err);
    process.exit(1);
  });
}
