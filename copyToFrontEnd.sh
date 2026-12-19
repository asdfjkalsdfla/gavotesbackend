#!/usr/bin/env bash
set -e

mkdir -p data/frontend/absentee
mkdir -p data/frontend/electionResults
mkdir -p data/frontend/demographics
mkdir -p data/frontend/shapeFiles

elections=( 2016_general 2018_general 2020_general 2021_senate_runoff 2022_general 2022_runoff 2024_general 2026_general )

levels=(
    "statewide:state"
    "county:county"
    "county_precinct:precinct"
)

for election in "${elections[@]}"
do
    for item in "${levels[@]}"
    do
        level="${item%%:*}"
        suffix="${item##*:}"
        if [ -d ./data/absenteeSummary/$election/$level.json ]; then
            cp -v ./data/absenteeSummary/$election/$level.json/part*.txt ./data/frontend/absentee/absenteeSummary-$election-$suffix.json
        fi
        if [ -d ./data/electionResultsSummary/$election/$level.json ]; then
            cp -v ./data/electionResultsSummary/$election/$level.json/part*.txt ./data/frontend/electionResults/electionResultsSummary-$election-$suffix.json
        fi
    done
done

# Copy 2024 simplified precinct shapefiles and precinct ID-to-name lookup
cp -v ./data/geojson/precincts/2024_simple/GA_precincts_simple_2024.json ./data/frontend/shapeFiles/.
cp -v ./data/geojson/precincts/2024_simple/GA_precincts_2024_*_simple.json ./data/frontend/shapeFiles/.
cp -v ./data/geojson/precincts/2024_simple/GA_precincts_id_to_name.csv ./data/frontend/shapeFiles/.

exit 0