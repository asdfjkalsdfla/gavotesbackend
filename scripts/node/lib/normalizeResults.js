const DEFAULT_RACES = [
  "US Senate",
  "Governor",
  "President of the United States",
  "President",
];

const normalizeMode = (modeOriginal) => {
  const raw = String(modeOriginal ?? "").trim();
  if (raw === "Absentee by Mail" || raw === "Absentee by Mail Votes") {
    return "Absentee by Mail Votes";
  }
  if (
    raw === "Advanced Voting" ||
    raw === "Advance Voting" ||
    raw === "Advance Voting Votes" ||
    raw === "Advanced Voting Votes"
  ) {
    return "Advance Voting Votes";
  }
  if (raw === "Election Day" || raw === "Election Day Votes") {
    return "Election Day Votes";
  }
  if (raw === "Provisional" || raw === "Provisional Votes") {
    return "Provisional Votes";
  }
  return raw;
};

const normalizeParty = (partyOriginal, candidateName = "") => {
  const upper = String(partyOriginal ?? "").trim().toUpperCase();
  if (upper === "REP" || upper === "REPUBLICAN") return "republican";
  if (upper === "DEM" || upper === "DEMOCRATIC") return "democratic";

  const cand = String(candidateName ?? "");
  if (cand.includes("(Dem)") || cand.includes("Dem")) {
    return "democratic";
  }
  if (cand.includes("(Rep)") || cand.includes("Rep")) {
    return "republican";
  }
  return "other";
};

// Fallback party mapping for legacy Clarity files where party tags are omitted.
const candidateNameToParty = (candidate) => {
  const candidateCaps = String(candidate ?? "").toUpperCase();
  if (
    candidateCaps.includes("LOEFFLER") ||
    candidateCaps.includes("TRUMP") ||
    candidateCaps.includes("PERDUE") ||
    candidateCaps.includes("KEMP") ||
    candidateCaps.includes("WALKER")
  ) {
    return "republican";
  }
  if (
    candidateCaps.includes("BIDEN") ||
    candidateCaps.includes("OSSOFF") ||
    candidateCaps.includes("WARNOCK") ||
    candidateCaps.includes("ABRAMS") ||
    candidateCaps.includes("CLINTON")
  ) {
    return "democratic";
  }
  return "other";
};

const escapeCsvField = (value) => String(value ?? "").replace(/"/g, '""');

const formatCsvRow = ({ race, county, precinct, candidate, party, mode, votes }) =>
  `"${escapeCsvField(race)}","${escapeCsvField(county)}","${escapeCsvField(
    precinct
  )}","${escapeCsvField(candidate)}","${escapeCsvField(party)}","${escapeCsvField(
    mode
  )}",${votes}\n`;

const extractSosExportRows = (data, racesFilter = DEFAULT_RACES) => {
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

  const rows = [];
  const localResults = data.localResults || [];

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
        !racesFilter.some((r) => contestName === r || contestName.startsWith(r))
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
              rows.push({
                race: contestName,
                county,
                precinct: precinctName,
                candidate,
                party,
                mode,
                votes,
              });
            }
          });

          if (totalVotesByMode === 0) {
            const votes = precinct.voteCount || 0;
            if (votes > 0) {
              rows.push({
                race: contestName,
                county,
                precinct: precinctName,
                candidate,
                party,
                mode: "Unknown",
                votes,
              });
            }
          }
        });
      });
    });
  });

  return rows;
};

module.exports = {
  DEFAULT_RACES,
  candidateNameToParty,
  escapeCsvField,
  extractSosExportRows,
  formatCsvRow,
  normalizeMode,
  normalizeParty,
};
