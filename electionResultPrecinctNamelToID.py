#!/usr/bin/env python3
import os
import re
import pandas as pd
from thefuzz import process
import argparse

ABBREV_MAP = {
    "ST": "SAINT",
    "CTR": "CENTER",
    "COMM": "COMMUNITY",
    "REC": "RECREATION",
    "COMPX": "COMPLEX",
    "ELEM": "ELEMENTARY",
    "SCH": "SCHOOL",
    "CH": "CHURCH",
    "CHUR": "CHURCH",
    "BLDG": "BUILDING",
    "DEPT": "DEPARTMENT",
    "RD": "ROAD",
    "MT": "MOUNT",
    "BAPT": "BAPTIST",
    "METH": "METHODIST",
    "PRESB": "PRESBYTERIAN",
    "ADMIN": "ADMINISTRATION",
    "SR": "SENIOR",
    "JR": "JUNIOR",
    "CO": "COUNTY",
    "LIB": "LIBRARY",
    "MEM": "MEMORIAL",
    "ASSOC": "ASSOCIATION",
    "N": "NORTH",
    "S": "SOUTH",
    "E": "EAST",
    "W": "WEST",
}


def normalize_name(name: str) -> str:
    s = str(name).upper().strip()
    # Remove parenthetical municipal suffixes like "(DEC)" or "(STC)"
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"[^A-Z0-9\s]", " ", s)
    tokens = [ABBREV_MAP.get(tok, tok) for tok in s.split()]
    return " ".join(tokens)


parser = argparse.ArgumentParser()
parser.add_argument("race")
parser.add_argument("--raceYear", help="the year of the election")
parser.add_argument("--mapYear", default="2024",
                    help="specifies the precinct shapefile year")
parser.add_argument("--county", help="specifies the county")
args = parser.parse_args()
race = args.race
if isinstance(args.raceYear, str):
    raceYear = args.raceYear
else:
    raceYear = race

mapYear = args.mapYear


# Get Precincts from Election Results
electionResultsFileLoc = 'data/electionResults/'+raceYear+'/'+race+'.csv'
if not (os.path.isfile(electionResultsFileLoc)):
    print("Election File Doesn't Exist:", electionResultsFileLoc)
    exit(-1)

electionResults = pd.read_csv(electionResultsFileLoc, low_memory=False)

electionResultsCountiesAndPrecincts = electionResults[[
    'county', 'precinct']].dropna().drop_duplicates()
electionResultsCountiesAndPrecincts['county'] = electionResultsCountiesAndPrecincts['county'].astype(str).str.upper().str.strip()
electionResultsCountiesAndPrecincts['precinct'] = electionResultsCountiesAndPrecincts['precinct'].astype(str)
if args.county:
    electionResultsCountiesAndPrecincts = electionResultsCountiesAndPrecincts[
        electionResultsCountiesAndPrecincts['county'] == args.county.upper()]
electionResultsCounties = electionResultsCountiesAndPrecincts['county'].unique(
).tolist()

# Get Precincts from Map
mapPrecinctsFileLoc = 'data/geojson/precincts/' + \
    mapYear+'_simple/GA_precincts_id_to_name.csv'
if not (os.path.isfile(mapPrecinctsFileLoc)):
    print("Map Precinct File Doesn't Exist:", mapPrecinctsFileLoc)
    exit(-1)
mapCountyPrecinctList = pd.read_csv(mapPrecinctsFileLoc, dtype=str)
mapCountyPrecinctList = mapCountyPrecinctList.dropna(subset=['county', 'precinct'])
mapCountyPrecinctList['county'] = mapCountyPrecinctList['county'].str.upper().str.strip()
mapCountyPrecinctList['precinct'] = mapCountyPrecinctList['precinct'].str.upper().str.strip()
mapCountyPrecinctList['precinctName'] = mapCountyPrecinctList['precinctName'].fillna('').str.strip()
mapCountyPrecinctList['matchLabel'] = mapCountyPrecinctList['precinctName']
mapCountyPrecinctList['normLabel'] = mapCountyPrecinctList['precinctName'].apply(normalize_name)

# Get Manually Set Map Between Election Result ID and Map ID (strictly matching mapYear)
manualLinkElectionResultToMapIDLoc = 'data/electionResults/' + \
    raceYear+'/'+race+'_map_'+mapYear+'_ids_manual.csv'
if os.path.isfile(manualLinkElectionResultToMapIDLoc):
    manualMapLabelToOverrides = pd.read_csv(
        manualLinkElectionResultToMapIDLoc, dtype={'precinct': 'string'})
else:
    manualMapLabelToOverrides = None

if manualMapLabelToOverrides is not None and len(manualMapLabelToOverrides) > 0:
    manualMapLabelToOverrides['county'] = manualMapLabelToOverrides['county'].astype(str).str.upper().str.strip()
    manualMapLabelToOverrides['precinct'] = manualMapLabelToOverrides['precinct'].astype(str).str.upper().str.strip()

outPath = 'data/electionResults/'+raceYear+'/' + \
    race+'_map_'+mapYear+'_ids.csv'
f = open(outPath, "w")
f.write('county,precinct,mapPrecinctName,electionResultsPrecinctName,score\n')

for county in electionResultsCounties:
    mapPrecincts = mapCountyPrecinctList[mapCountyPrecinctList['county'] == county]
    if len(mapPrecincts) == 0:
        continue

    precinctsInCounty = electionResultsCountiesAndPrecincts[
        electionResultsCountiesAndPrecincts['county'] == county]['precinct'].tolist()

    id_to_name = dict(zip(mapPrecincts['precinct'], mapPrecincts['precinctName']))
    id_nozero_to_id = {}
    for pid in mapPrecincts['precinct']:
        nz = pid.lstrip('0') or '0'
        if nz not in id_nozero_to_id:
            id_nozero_to_id[nz] = pid
        else:
            id_nozero_to_id[nz] = None  # ambiguous

    upper_name_to_id = dict(zip(mapPrecincts['precinctName'].str.upper(), mapPrecincts['precinct']))
    norm_name_to_id = dict(zip(mapPrecincts['normLabel'], mapPrecincts['precinct']))
    norm_labels = list(norm_name_to_id.keys())

    for precinct in precinctsInCounty:
        p_stripped = precinct.strip()
        p_upper = p_stripped.upper()
        p_norm = normalize_name(p_stripped)
        first_tok = p_upper.split(' ')[0].split('-')[0].strip() if p_upper else ''
        first_space_tok = p_upper.split(' ')[0].strip() if p_upper else ''

        precinctID = None
        mapLabelMatched = None

        # 1. Manual overrides (only if target precinct ID exists in this mapYear)
        if manualMapLabelToOverrides is not None and len(manualMapLabelToOverrides) > 0:
            overrides = manualMapLabelToOverrides[
                (manualMapLabelToOverrides['county'] == county) &
                (manualMapLabelToOverrides['electionResultsPrecinctName'] == precinct)
            ]
            if len(overrides) > 0:
                candidate_id = str(overrides.iloc[0]['precinct']).upper().strip()
                if candidate_id in id_to_name:
                    precinctID = candidate_id
                    mapLabelMatched = (id_to_name[candidate_id], 100)
                else:
                    cand_nz = candidate_id.lstrip('0') or '0'
                    if cand_nz in id_nozero_to_id and id_nozero_to_id[cand_nz] is not None:
                        precinctID = id_nozero_to_id[cand_nz]
                        mapLabelMatched = (id_to_name[precinctID], 100)

        # 2. Single-precinct county
        if precinctID is None and len(id_to_name) == 1:
            precinctID = next(iter(id_to_name.keys()))
            mapLabelMatched = (id_to_name[precinctID], 100)

        # 3. Exact match on precinct ID
        if precinctID is None and p_upper in id_to_name:
            precinctID = p_upper
            mapLabelMatched = (id_to_name[precinctID], 100)

        # 4. Exact match on precinct ID ignoring leading zeros (unambiguous)
        if precinctID is None:
            p_nz = p_upper.lstrip('0') or '0'
            if p_nz in id_nozero_to_id and id_nozero_to_id[p_nz] is not None:
                precinctID = id_nozero_to_id[p_nz]
                mapLabelMatched = (id_to_name[precinctID], 100)

        # 5. Exact match on precinctName (raw or normalized)
        if precinctID is None and p_upper in upper_name_to_id:
            precinctID = upper_name_to_id[p_upper]
            mapLabelMatched = (id_to_name[precinctID], 100)
        if precinctID is None and p_norm in norm_name_to_id:
            precinctID = norm_name_to_id[p_norm]
            mapLabelMatched = (id_to_name[precinctID], 99)

        # 6. Leading-token precinct ID match (handles CHATHAM "1-01 ..." / "1-01C ...", WARE, FORSYTH, etc.)
        if precinctID is None:
            for cand in [first_space_tok, first_space_tok + 'C', first_tok, first_tok + 'C']:
                if cand and cand in id_to_name:
                    precinctID = cand
                    mapLabelMatched = (id_to_name[precinctID], 98)
                    break

        # 7. Fuzzy match on normalized precinctName
        if precinctID is None:
            best = process.extractOne(p_norm, norm_labels)
            if best is not None:
                precinctID = norm_name_to_id[best[0]]
                mapLabelMatched = (id_to_name[precinctID], best[1])
            else:
                precinctID = "??"
                mapLabelMatched = ("??", 0)

        safe_map_label = str(mapLabelMatched[0]).replace('"', '""')
        safe_er_name = str(precinct).replace('"', '""')
        line = '{county},{precinctID},"{mapLabelMatched}","{precinct}",{score:.2f}'.format(
            county=county,
            precinctID=precinctID,
            precinct=safe_er_name,
            mapLabelMatched=safe_map_label,
            score=mapLabelMatched[1],
        )
        f.write(line + "\n")
        if mapLabelMatched[1] < 85:
            print(line)

f.close()
