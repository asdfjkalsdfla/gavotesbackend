# GA Votes Backend

Data pipelines for Georgia election results, absentee/early voting summaries, precinct geospatial crosswalks, and voter history publishing—powered by **DuckDB** (Python) and lightweight **Node.js** utilities (Puppeteer / Turf).

## Setup

```bash
# 1. Install Python dependencies (managed by uv)
uv sync

# 2. Install Node.js dependencies (managed by pnpm)
pnpm install

# 3. Configure local AWS / deployment targets (gitignored)
cp .env.example .env
# Edit .env with your S3 buckets, CloudFront IDs, and DynamoDB table name
```

## Project Layout

```text
├── config/
│   ├── elections.json               # Static election metadata (single source of truth)
│   ├── normalization_tables.json    # County, precinct, street suffix, and directional tables
│   └── precinct_overrides/          # Hand-curated manual precinct ID overrides
├── src/gavote/
│   ├── cli.py                       # Unified `gavote` CLI entrypoint
│   ├── deploy.py                    # Stage & deploy static JSONs to S3/CloudFront (boto3)
│   ├── common/                      # Config/.env loading, DuckDB helpers, normalization
│   ├── elections/                   # Download, precinct mapping, and DuckDB summarizers
│   ├── geo/                         # Spatial (Census block) & empirical 2026 crosswalks
│   └── voter_history/               # Profile cleaning, TIGER/fuzzy overrides, DynamoDB sync
├── scripts/
│   ├── node/                        # Election result pullers, Puppeteer absentee downloader, Turf tools
│   ├── geo/                         # Shapefile download & simplification script
│   └── voter_history/               # Fixed-width CSV converter & frontend copy helper
├── tests/                           # Python (`unittest`) and Node (`node --test`) suites
├── experiments/                     # Prototypes and retired backends (D1, Typesense, geocode)
└── data/                            # Local raw inputs and generated outputs (gitignored)
```

## Common Workflows (`gavote` CLI)

Run `uv run gavote --help` to see all top-level commands.

### Absentee & Election Results

```bash
# Download raw absentee CSVs (interactive browser window for GA SOS portal)
uv run gavote download absentee 2026_general

# Pull or convert election results to standardized CSV
uv run gavote download results 2024_general --source sos-api -r "President"
uv run gavote download results 2026_general --source sos-export -i data/electionResults/export-2026.json

# Map raw precinct names/codes to shapefile precinct IDs
uv run gavote map results 2024_general --raceYear 2024 --mapYear 2024
uv run gavote map absentee 2024_general --absenteeDir data/absentee/2024/data --mapYear 2024

# Summarize locally with DuckDB (statewide, county, county_precinct JSONs)
uv run gavote summarize 2026_general --absentee-only
uv run gavote summarize 2026_general --results-only
uv run gavote summarize 2026_general
uv run gavote summarize --all

# Stage to data/frontend/ and deploy to S3/CloudFront (add --dry-run to preview)
uv run gavote deploy stage 2026_general --upload
uv run gavote deploy stage --all --upload
uv run gavote deploy promote
```

### Precinct Crosswalks

```bash
# Population-weighted Census block spatial crosswalks
uv run gavote crosswalk --targetYear 2024 --sourceYears 2016 2018 2020 2022

# Empirical 2026 -> 2024 voter-registration crosswalk
uv run gavote crosswalk-2026
```

### Voter History & DynamoDB

```bash
# Run DuckDB voter history stages (see `--help` for all stages)
uv run gavote voter-history process build-profiles --incremental
uv run gavote voter-history process clean-profiles
uv run gavote voter-history process build-counties
uv run gavote voter-history process build-history
uv run gavote voter-history process pull-elections

# Refresh Census TIGER/Line reference data & Tier 2/3 address overrides
uv run gavote voter-history fetch-tiger
uv run gavote voter-history overrides

# Deploy DynamoDB snapshot tables & daily accepted absentee overlay
uv run gavote voter-history deploy-dynamo --env beta --dry-run
uv run gavote voter-history sync-current --election 2026_general
```

## Testing & Linting

```bash
uv run ruff check src tests
uv run python -m unittest discover -s tests -v
pnpm test
```
