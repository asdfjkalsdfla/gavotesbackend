const test = require("node:test");
const assert = require("node:assert/strict");

const {
  candidateNameToParty,
  escapeCsvField,
  extractSosExportRows,
  formatCsvRow,
  normalizeMode,
  normalizeParty,
} = require("../scripts/node/lib/normalizeResults");

test("normalizeMode standardizes voting mode labels", () => {
  assert.equal(normalizeMode("Absentee by Mail"), "Absentee by Mail Votes");
  assert.equal(normalizeMode("Advanced Voting"), "Advance Voting Votes");
  assert.equal(normalizeMode("Advance Voting"), "Advance Voting Votes");
  assert.equal(normalizeMode("Election Day"), "Election Day Votes");
  assert.equal(normalizeMode("Provisional"), "Provisional Votes");
  assert.equal(normalizeMode("Advance Voting Votes"), "Advance Voting Votes");
});

test("normalizeParty handles party codes and candidate name fallbacks", () => {
  assert.equal(normalizeParty("REP", "Jane Doe"), "republican");
  assert.equal(normalizeParty("Democratic", "John Doe"), "democratic");
  assert.equal(normalizeParty("", "John Doe (Dem)"), "democratic");
  assert.equal(normalizeParty("", "Jane Doe (Rep)"), "republican");
  assert.equal(normalizeParty("LIB", "Alex Third"), "other");
});

test("candidateNameToParty maps legacy candidates", () => {
  assert.equal(candidateNameToParty("Raphael Warnock"), "democratic");
  assert.equal(candidateNameToParty("Brian Kemp"), "republican");
  assert.equal(candidateNameToParty("Shane Hazel"), "other");
});

test("escapeCsvField and formatCsvRow quote embedded quotes properly", () => {
  assert.equal(escapeCsvField('A "Quoted" Name'), 'A ""Quoted"" Name');
  const line = formatCsvRow({
    race: "Governor",
    county: "Fulton",
    precinct: '01A "North"',
    candidate: "Jane Doe",
    party: "democratic",
    mode: "Election Day Votes",
    votes: 42,
  });
  assert.equal(
    line,
    '"Governor","Fulton","01A ""North""","Jane Doe","democratic","Election Day Votes",42\n'
  );
});

test("extractSosExportRows parses SOS JSON export with race filtering and mode fallback", () => {
  const sample = {
    results: {
      ballotItems: [
        {
          id: "c1",
          name: "US Senate / Special Election",
          ballotOptions: [
            { id: "o1", name: "Candidate A", politicalParty: "Dem" },
            { id: "o2", name: "Candidate B", politicalParty: "Rep" },
          ],
        },
        {
          id: "c2",
          name: "Local Soil Supervisor",
          ballotOptions: [{ id: "o3", name: "Local C", politicalParty: "" }],
        },
      ],
    },
    localResults: [
      {
        name: "Fulton County",
        ballotItems: [
          {
            id: "c1",
            name: "US Senate",
            ballotOptions: [
              {
                id: "o1",
                name: "Candidate A",
                precinctResults: [
                  {
                    name: "01A",
                    groupResults: [
                      { groupName: "Election Day", voteCount: 100 },
                      { groupName: "Absentee by Mail", voteCount: 0 },
                    ],
                  },
                ],
              },
              {
                id: "o2",
                name: "Candidate B",
                precinctResults: [
                  {
                    name: "01A",
                    voteCount: 55,
                    groupResults: [],
                  },
                ],
              },
            ],
          },
          {
            id: "c2",
            name: "Local Soil Supervisor",
            ballotOptions: [
              {
                id: "o3",
                name: "Local C",
                precinctResults: [{ name: "01A", voteCount: 10, groupResults: [] }],
              },
            ],
          },
        ],
      },
    ],
  };

  const rows = extractSosExportRows(sample);
  assert.equal(rows.length, 2);
  assert.deepEqual(rows[0], {
    race: "US Senate",
    county: "Fulton",
    precinct: "01A",
    candidate: "Candidate A",
    party: "democratic",
    mode: "Election Day Votes",
    votes: 100,
  });
  assert.deepEqual(rows[1], {
    race: "US Senate",
    county: "Fulton",
    precinct: "01A",
    candidate: "Candidate B",
    party: "republican",
    mode: "Unknown",
    votes: 55,
  });

  const allRows = extractSosExportRows(sample, null);
  assert.equal(allRows.length, 3);
});
