import argparse
import glob
import json
import os
import shutil

import pyspark.pandas as ps
import pyspark.sql.functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from gavote.common.config import find_excludes_file, load_elections
from gavote.common.spark import create_spark_session as _create_spark_session
from gavote.voter_history.normalize import (
    extract_zip5,
    normalize_city_deterministic,
    normalize_county,
    normalize_person_name,
    normalize_street_deterministic,
)

VOTER_PROFILES_OUTPUT = "data/votehistory/dataVoters.parquet"
VOTER_PROFILES_OUTPUT_TMP = "data/votehistory/dataVoters_tmp.parquet"
VOTER_PROFILES_CLEAN_OUTPUT = "data/votehistory/dataVoters_clean.parquet"
OVERRIDES_DIR = "data/voterHistory_overrides"


def create_spark_session():
    return _create_spark_session(
        app_name="GAVotesVisual",
        master="local[6]",
        driver_memory="8g",
        executor_memory="8g",
        max_result_size="4g",
        bind_localhost=True,
    )


def _load_exclude_ids() -> list[int]:
    excludes_path = find_excludes_file()
    if not excludes_path.exists():
        return []
    with open(excludes_path, encoding="utf-8") as f:
        return [int(line.strip()) for line in f if line.strip()]
        



def build_voter_profiles_from_absentee(spark, incremental=False):
    """Build voter profiles from the absentee data files.

    When incremental=True, only elections marked "new": True in the
    elections list below are read, and the result is merged with the
    existing VOTER_PROFILES_OUTPUT parquet instead of reprocessing every
    election from scratch.
    """
    schema = StructType([StructField("CountyName", StringType(), True)]) \
        .add("Voter Registration #", IntegerType(), True) \
        .add("Last Name", StringType()) \
        .add("First Name", StringType()) \
        .add("Middle Name", StringType(), True) \
        .add("Suffix", StringType(), True) \
        .add("Street #", StringType()) \
        .add("Street Name", StringType(), True) \
        .add("Apt/Unit", StringType(), True) \
        .add("City", StringType(), True) \
        .add("State", StringType(), True) \
        .add("Zip Code", StringType())

    # Load elections and priorities from config/elections.json (single source of truth).
    elections = [
        e for e in load_elections() if e.voter_history_priority is not None and e.absentee_files
    ]
    elections.sort(key=lambda e: e.voter_history_priority or 0.0, reverse=True)

    dfAll = None
    for election in elections:
        if incremental and not election.voter_history_new:
            continue
        files = sorted(glob.glob(os.path.join(election.absentee_files, "*.csv")))
        if not files:
            continue
        dfNew = spark.read.options(delimiter=",", header=True, dateFormat="yyyyMMdd", ignoreTrailingWhiteSpace=True) \
            .schema(schema).csv(files)
        dfNew = dfNew.withColumn("absenteeDataYear", F.lit(election.voter_history_priority))
        if dfAll is None:
            dfAll = dfNew
        else:
            dfAll = dfNew.unionByName(dfAll)

    if incremental and dfAll is None:
        print("No new absentee files found since last run, skipping voter profile rebuild.")
        return

    dfAll = dfAll.withColumnsRenamed({
        "Voter Registration #": "id",
        "First Name": "firstName",
        "Middle Name": "middleName",
        "Last Name": "lastName",
        "Street #": "streetNumber",
        "Street Name": "streetName",
        "City": "city",
        "State": "state",
        "Zip Code": "zip",
        "CountyName": "countyCurrent",
    })

    dfAll = dfAll.withColumns({
        "firstName": F.initcap(F.col("firstName")),
        "middleName": F.initcap(F.col("middleName")),
        "lastName": F.initcap(F.col("lastName")),
        "streetName": F.initcap(F.col("streetName")),
        "city": F.initcap(F.col("city")),
        "zip": F.initcap(F.col("zip")),
        "countyCurrent": F.initcap(F.col("countyCurrent")),
    })

    if incremental and os.path.exists(VOTER_PROFILES_OUTPUT):
        dfExisting = spark.read.parquet(VOTER_PROFILES_OUTPUT)
        dfAll = dfAll.unionByName(dfExisting)

    # Pick exactly 1 canonical profile per voter ID (highest absenteeDataYear, deterministic tie-breaker)
    w_latest = Window.partitionBy("id").orderBy(
        F.col("absenteeDataYear").desc_nulls_last(),
        F.col("countyCurrent").asc_nulls_last(),
        F.col("city").asc_nulls_last(),
        F.col("streetName").asc_nulls_last(),
    )
    dfVoterInfoFromAbsentee = (
        dfAll.withColumn("_rn", F.row_number().over(w_latest))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    if incremental and os.path.exists(VOTER_PROFILES_OUTPUT):
        # Write to a temp location first since we're reading from
        # VOTER_PROFILES_OUTPUT above; overwriting it directly would corrupt
        # the source data mid-read.
        if os.path.exists(VOTER_PROFILES_OUTPUT_TMP):
            shutil.rmtree(VOTER_PROFILES_OUTPUT_TMP)
        dfVoterInfoFromAbsentee.write.mode("overwrite").partitionBy("countyCurrent").parquet(VOTER_PROFILES_OUTPUT_TMP)
        shutil.rmtree(VOTER_PROFILES_OUTPUT)
        shutil.move(VOTER_PROFILES_OUTPUT_TMP, VOTER_PROFILES_OUTPUT)
    else:
        dfVoterInfoFromAbsentee.write.mode("overwrite").partitionBy("countyCurrent").parquet(VOTER_PROFILES_OUTPUT)


def load_voter_history_pre2023_to_parquet(spark):
    expectedColumns = [
        "County Number", "Registration Number", "Election Date", "Election Type",
        "Party", "Absentee", "Provisional", "Supplemental",
    ]

    # Reading the whole glob in one shot forces Spark to bind every file's
    # rows to a single shared column order (taken from whichever file it
    # samples first) *positionally*, regardless of that file's own header
    # order. Files here don't all use the same physical column order, so we
    # read + normalize each file individually (each file's own header
    # correctly determines its own column order) and union the results.
    files = sorted(glob.glob("data/votehistory/data/*.csv"))
    dfAll = None
    for file in files:
        dfFile = spark.read.options(delimiter=",", header=True, enforceSchema=False, ignoreTrailingWhiteSpace=True) \
            .csv(file)

        missing = [c for c in expectedColumns if c not in dfFile.columns]
        if missing:
            raise ValueError(f"{file} is missing expected column(s): {missing}")

        dfFile = dfFile.select(
            F.col("County Number").cast(IntegerType()).alias("county"),
            F.col("Registration Number").cast(IntegerType()).alias("id"),
            F.to_date(F.col("Election Date"), "yyyyMMdd").alias("election"),
            F.col("Election Type").cast(IntegerType()).alias("Election Type"),
            F.col("Party").alias("party"),
            (F.col("Absentee") == "Y").alias("absentee"),
            (F.col("Provisional") == "Y").alias("provisional"),
            (F.col("Supplemental") == "Y").alias("supplemental"),
        )
        dfAll = dfFile if dfAll is None else dfAll.unionByName(dfFile)

    dfAll.write.mode("overwrite").partitionBy("election").parquet("data/votehistory/data.parquet")


def load_voter_history_2023_to_parquet(spark):
    expectedColumns = [
        "County Name", "Voter Registration Number", "Election Date", "Election Type",
        "Party", "Ballot Style", "Absentee", "Provisional", "Supplemental",
    ]

    # See load_voter_history_pre2023_to_parquet: reading the whole glob at
    # once binds every file's rows to one shared column order positionally,
    # which silently corrupts files whose header order differs (e.g. some
    # files here have "Election Date"/"County Name" swapped). Read + normalize
    # each file individually instead.
    files = sorted(glob.glob("data/votehistory/data/*.csv"))
    dfAll = None
    for file in files:
        dfFile = spark.read.options(delimiter=",", header=True, enforceSchema=False, ignoreTrailingWhiteSpace=True) \
            .csv(file)

        missing = [c for c in expectedColumns if c not in dfFile.columns]
        if missing:
            raise ValueError(f"{file} is missing expected column(s): {missing}")

        dfFile = dfFile.select(
            F.col("County Name").alias("County Name"),
            F.col("Voter Registration Number").cast(IntegerType()).alias("id"),
            F.to_date(F.col("Election Date"), "MM/dd/yyyy").alias("election"),
            F.col("Election Type").alias("Election Type Description"),
            F.when(F.col("Party") == "DEMOCRAT", "D").when(F.col("Party") == "REPUBLICAN", "R").otherwise("").alias("party"),
            F.col("Ballot Style").alias("Ballot Style"),
            (F.col("Absentee") == "Y").alias("absentee"),
            (F.col("Provisional") == "Y").alias("provisional"),
            (F.col("Supplemental") == "Y").alias("supplemental"),
        )
        dfAll = dfFile if dfAll is None else dfAll.unionByName(dfFile)

    # Overwrite only the election partition(s) present in dfAll so re-ingesting
    # an updated election file (e.g. 2026_A-12601.zip) replaces that partition
    # cleanly instead of appending duplicate rows.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    dfAll.write.mode("overwrite").partitionBy("election").parquet("data/votehistory/data.parquet")


def clean_voter_profiles(spark, overrides_dir=OVERRIDES_DIR):
    """Apply Tier 1 (deterministic USPS/casing/dedup), Tier 2 (TIGER/Line + ZIP city),
    and Tier 3 (fuzzy cluster overrides) to dataVoters.parquet -> dataVoters_clean.parquet.

    Preserves raw dataVoters.parquet untouched so override generation remains reproducible.
    """
    dfRaw = spark.read.parquet(VOTER_PROFILES_OUTPUT)

    # Deduplicate by voter id (fixes historical ties on max absenteeDataYear)
    w_dedup = Window.partitionBy("id").orderBy(
        F.col("absenteeDataYear").desc_nulls_last(),
        F.col("countyCurrent").asc_nulls_last(),
        F.col("city").asc_nulls_last(),
        F.col("streetName").asc_nulls_last(),
    )
    df = (
        dfRaw.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Tier 1 deterministic UDFs (lambda wrappers avoid Spark type-hint eval warning)
    udf_county = F.udf(lambda s: normalize_county(s), StringType())
    udf_city = F.udf(lambda s: normalize_city_deterministic(s), StringType())
    udf_street = F.udf(lambda s: normalize_street_deterministic(s), StringType())
    udf_name = F.udf(lambda s: normalize_person_name(s), StringType())
    udf_zip5 = F.udf(lambda s: extract_zip5(s), StringType())

    df = df.withColumns({
        "countyCurrent": udf_county(F.col("countyCurrent")),
        "city_t1": udf_city(F.col("city")),
        "street_t1": udf_street(F.col("streetName")),
        "zip5": udf_zip5(F.col("zip")),
        "firstName": udf_name(F.col("firstName")),
        "middleName": udf_name(F.col("middleName")),
        "lastName": udf_name(F.col("lastName")),
    })

    # Tier 2A: Recover blank / ZIP-in-city rows via (county, zip5) -> canonical_city
    zip_csv = os.path.join(overrides_dir, "zip_city_fallback.csv")
    if os.path.exists(zip_csv):
        dfZipMap = (
            spark.read.options(header=True)
            .csv(zip_csv)
            .select(
                F.col("county").alias("_z_county"),
                F.col("zip5").alias("_z_zip5"),
                F.col("canonical_city").alias("_z_city"),
            )
        )
        # Also prepare a zip5-only fallback for rare county/zip mismatches
        dfZipOnly = (
            spark.read.options(header=True)
            .csv(zip_csv)
            .withColumn("_cnt", F.col("voter_count").cast("long"))
            .withColumn(
                "_zrn",
                F.row_number().over(Window.partitionBy("zip5").orderBy(F.col("_cnt").desc())),
            )
            .filter(F.col("_zrn") == 1)
            .select(F.col("zip5").alias("_zo_zip5"), F.col("canonical_city").alias("_zo_city"))
        )
        df = (
            df.join(
                F.broadcast(dfZipMap),
                (df["countyCurrent"] == dfZipMap["_z_county"]) & (df["zip5"] == dfZipMap["_z_zip5"]),
                how="left",
            )
            .join(F.broadcast(dfZipOnly), df["zip5"] == dfZipOnly["_zo_zip5"], how="left")
            .withColumn("city_t1", F.coalesce(F.col("city_t1"), F.col("_z_city"), F.col("_zo_city")))
            .drop("_z_county", "_z_zip5", "_z_city", "_zo_zip5", "_zo_city")
        )

    # Tier 2A: Apply city typo overrides
    city_csv = os.path.join(overrides_dir, "city_overrides.csv")
    if os.path.exists(city_csv):
        dfCityMap = (
            spark.read.options(header=True)
            .csv(city_csv)
            .select(
                F.col("county").alias("_c_county"),
                F.col("city_t1").alias("_c_city_t1"),
                F.col("canonical_city").alias("_c_canon"),
            )
        )
        df = (
            df.join(
                F.broadcast(dfCityMap),
                (df["countyCurrent"] == dfCityMap["_c_county"]) & (df["city_t1"] == dfCityMap["_c_city_t1"]),
                how="left",
            )
            .withColumn("city", F.coalesce(F.col("_c_canon"), F.col("city_t1")))
            .drop("_c_county", "_c_city_t1", "_c_canon")
        )
    else:
        df = df.withColumn("city", F.col("city_t1"))

    # Tier 2B (TIGER/Line) + Tier 3 (fuzzy cluster) street overrides
    street_csv = os.path.join(overrides_dir, "street_overrides.csv")
    if os.path.exists(street_csv):
        dfStreetMap = (
            spark.read.options(header=True)
            .csv(street_csv)
            .select(
                F.col("county").alias("_s_county"),
                F.col("city").alias("_s_city"),
                F.col("street_t1").alias("_s_street_t1"),
                F.col("canonical_street").alias("_s_canon"),
            )
        )
        df = (
            df.join(
                F.broadcast(dfStreetMap),
                (df["countyCurrent"] == dfStreetMap["_s_county"])
                & (df["city"] == dfStreetMap["_s_city"])
                & (df["street_t1"] == dfStreetMap["_s_street_t1"]),
                how="left",
            )
            .withColumn("streetName", F.coalesce(F.col("_s_canon"), F.col("street_t1")))
            .drop("_s_county", "_s_city", "_s_street_t1", "_s_canon")
        )
    else:
        df = df.withColumn("streetName", F.col("street_t1"))

    df = df.drop("city_t1", "street_t1", "zip5")
    df.write.mode("overwrite").partitionBy("countyCurrent").parquet(VOTER_PROFILES_CLEAN_OUTPUT)
    print(f"Wrote cleaned voter profiles to {VOTER_PROFILES_CLEAN_OUTPUT}")


def build_counties_json(spark, use_clean=True):
    """Regenerate data/voterHistory/counties/<County>.json from voter profiles."""
    source = VOTER_PROFILES_CLEAN_OUTPUT if (use_clean and os.path.exists(VOTER_PROFILES_CLEAN_OUTPUT)) else VOTER_PROFILES_OUTPUT
    dfVoters = spark.read.parquet(source)
    rows = (
        dfVoters.filter(
            F.col("countyCurrent").isNotNull()
            & (F.trim(F.col("countyCurrent")) != "")
            & F.col("city").isNotNull()
            & (F.trim(F.col("city")) != "")
        )
        .groupBy("countyCurrent")
        .agg(F.collect_set("city").alias("cities"))
        .collect()
    )
    out_dir = "data/voterHistory/counties"
    os.makedirs(out_dir, exist_ok=True)
    for fpath in glob.glob(os.path.join(out_dir, "*.json")):
        os.remove(fpath)
    for row in rows:
        county = row["countyCurrent"]
        cities = sorted(row["cities"])
        with open(os.path.join(out_dir, f"{county}.json"), "w", encoding="utf-8") as f:
            json.dump({"cities": cities, "id": county}, f)
    print(f"Wrote {len(rows)} county JSON files to {out_dir}")


def build_voter_history(spark, use_clean=True):
    excludeIds = _load_exclude_ids()

    profiles_path = (
        VOTER_PROFILES_CLEAN_OUTPUT
        if (use_clean and os.path.exists(VOTER_PROFILES_CLEAN_OUTPUT))
        else VOTER_PROFILES_OUTPUT
    )
    print(f"Building voter history DynamoDB exports from {profiles_path}...")
    dfVoterInfoFromAbsentee = spark.read.parquet(profiles_path)
    dfVoterInfoFromAbsentee = dfVoterInfoFromAbsentee.filter(~F.col("id").isin(excludeIds))
    df = spark.read.parquet("data/votehistory/data.parquet")

    dfWithAllGrouped = df.groupBy("id").agg(
        F.collect_list(F.struct("election", "county", "party", "absentee", "provisional", "supplemental")).alias("voterHistory")
    ).cache()

    dfWithAll = dfVoterInfoFromAbsentee.join(dfWithAllGrouped, "id", how="left")
    # dfWithAll.write.mode("overwrite").json("./data/voterHistory/test.json")

    # Generate DynamoDB JSON format compressed with Gzip
    def history_item(h):
        return F.struct(
            F.struct(
                F.when(h["election"].isNotNull(), F.struct(h["election"].cast("string").alias("S"))).alias("election"),
                F.when(h["county"].isNotNull(), F.struct(h["county"].cast("string").alias("N"))).alias("county"),
                F.when(h["party"].isNotNull(), F.struct(h["party"].alias("S"))).alias("party"),
                F.when(h["absentee"].isNotNull(), F.struct(h["absentee"].alias("BOOL"))).alias("absentee"),
                F.when(h["provisional"].isNotNull(), F.struct(h["provisional"].alias("BOOL"))).alias("provisional"),
                F.when(h["supplemental"].isNotNull(), F.struct(h["supplemental"].alias("BOOL"))).alias("supplemental"),
            ).alias("M")
        )

    item_struct = F.struct(
        F.when(F.col("id").isNotNull(), F.struct(F.col("id").cast("string").alias("N"))).alias("id"),
        F.when(F.col("absenteeDataYear").isNotNull(), F.struct(F.col("absenteeDataYear").cast("string").alias("N"))).alias("absenteeDataYear"),
        F.when(F.col("firstName").isNotNull(), F.struct(F.col("firstName").alias("S"))).alias("firstName"),
        F.when(F.col("middleName").isNotNull(), F.struct(F.col("middleName").alias("S"))).alias("middleName"),
        F.when(F.col("lastName").isNotNull(), F.struct(F.col("lastName").alias("S"))).alias("lastName"),
        F.when(F.col("streetNumber").isNotNull(), F.struct(F.col("streetNumber").alias("S"))).alias("streetNumber"),
        F.when(F.col("streetName").isNotNull(), F.struct(F.col("streetName").alias("S"))).alias("streetName"),
        F.when(F.col("city").isNotNull(), F.struct(F.col("city").alias("S"))).alias("city"),
        F.when(F.col("state").isNotNull(), F.struct(F.col("state").alias("S"))).alias("state"),
        F.when(F.col("zip").isNotNull(), F.struct(F.col("zip").alias("S"))).alias("zip"),
        F.when(F.col("countyCurrent").isNotNull(), F.struct(F.col("countyCurrent").alias("S"))).alias("countyCurrent"),
        F.when(F.col("voterHistory").isNotNull(), F.struct(F.transform(F.col("voterHistory"), history_item).alias("L"))).alias("voterHistory"),
    ).alias("Item")

    dfDynamo = dfWithAll.select(item_struct)
    dfDynamo.write.mode("overwrite").option("compression", "gzip").json("./data/voterHistory/voters_dynamodb.json.gz")


    dfLastVoted = df.groupby("id").agg(F.max(F.col("election")).alias("electionLastVoted"))
    dfVoterWithLast = dfVoterInfoFromAbsentee.join(dfLastVoted, "id", how="left")

    dfVotersByCityStreet = dfVoterWithLast.groupBy(["countyCurrent", "city", "streetName"]).agg(
        F.collect_list(F.struct("id", "firstName", "lastName", "electionLastVoted")).alias("voters")
    )
    # dfVotersByCityStreet.write.mode("overwrite").json("./data/voterHistory/county_city_street.json")

    def voter_item(v):
        return F.struct(
            F.struct(
                F.when(v["id"].isNotNull(), F.struct(v["id"].cast("string").alias("N"))).alias("id"),
                F.when(v["firstName"].isNotNull() & (F.trim(v["firstName"]) != ""), F.struct(v["firstName"].alias("S"))).alias("firstName"),
                F.when(v["lastName"].isNotNull() & (F.trim(v["lastName"]) != ""), F.struct(v["lastName"].alias("S"))).alias("lastName"),
                F.when(v["electionLastVoted"].isNotNull() & (F.trim(v["electionLastVoted"].cast("string")) != ""), F.struct(v["electionLastVoted"].cast("string").alias("S"))).alias("electionLastVoted"),
            ).alias("M")
        )

    street_item_struct = F.struct(
        F.when(F.concat_ws("_", F.col("countyCurrent"), F.col("city"), F.col("streetName")).isNotNull(), F.struct(F.concat_ws("_", F.col("countyCurrent"), F.col("city"), F.col("streetName")).alias("S"))).alias("id"),
        F.when(F.col("countyCurrent").isNotNull() & (F.trim(F.col("countyCurrent")) != ""), F.struct(F.col("countyCurrent").alias("S"))).alias("countyCurrent"),
        F.when(F.col("city").isNotNull() & (F.trim(F.col("city")) != ""), F.struct(F.col("city").alias("S"))).alias("city"),
        F.when(F.col("streetName").isNotNull() & (F.trim(F.col("streetName")) != ""), F.struct(F.col("streetName").alias("S"))).alias("streetName"),
        F.when(F.col("voters").isNotNull() & (F.size(F.col("voters")) > 0), F.struct(F.transform(F.col("voters"), voter_item).alias("L"))).alias("voters"),
    ).alias("Item")
    dfVotersByCityStreetDynamo = dfVotersByCityStreet.select(street_item_struct)
    dfVotersByCityStreetDynamo.write.mode("overwrite").option("compression", "gzip").json("./data/voterHistory/county_city_street_dynamodb.json.gz")

    dfStreetsByCity = dfVoterWithLast.groupBy(["countyCurrent", "city"]).agg(
        F.collect_set(F.col("streetName")).alias("streets")
    )
    # dfStreetsByCity.write.mode("overwrite").json("./data/voterHistory/county_city.json")

    clean_streets = F.filter(F.col("streets"), lambda s: s.isNotNull() & (F.trim(s) != ""))

    city_item_struct = F.struct(
        F.when(F.concat_ws("_", F.col("countyCurrent"), F.col("city")).isNotNull(), F.struct(F.concat_ws("_", F.col("countyCurrent"), F.col("city")).alias("S"))).alias("id"),
        F.when(F.col("countyCurrent").isNotNull() & (F.trim(F.col("countyCurrent")) != ""), F.struct(F.col("countyCurrent").alias("S"))).alias("countyCurrent"),
        F.when(F.col("city").isNotNull() & (F.trim(F.col("city")) != ""), F.struct(F.col("city").alias("S"))).alias("city"),
        F.when(F.size(clean_streets) > 0, F.struct(clean_streets.alias("SS"))).alias("streets"),
    ).alias("Item")
    dfStreetsByCityDynamo = dfStreetsByCity.select(city_item_struct)
    dfStreetsByCityDynamo.write.mode("overwrite").option("compression", "gzip").json("./data/voterHistory/county_city_dynamodb.json.gz")


def summarize_voter_history(spark):
    def cnt_cond(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    excludeIds = _load_exclude_ids()

    dfVoterInfoFromAbsentee = spark.read.parquet("data/votehistory/dataVoters.parquet")
    dfVoterInfoFromAbsentee = dfVoterInfoFromAbsentee.filter(~F.col("id").isin(excludeIds))
    df = spark.read.parquet("data/votehistory/data.parquet")
    df = dfVoterInfoFromAbsentee.join(df, "id", how="left")

    dfSummary = df.groupBy("id").agg(
        F.count(F.col("id")).alias("totalElections"),
        cnt_cond(F.col("party") == "D").alias("primaryElectionsD"),
        cnt_cond(F.col("party") == "R").alias("primaryElectionsR"),
        cnt_cond(F.col("party") == "NP").alias("primaryElectionsNP"),
        F.sum(F.col("absentee").cast("long")).alias("absentee"),
        F.sum(F.col("provisional").cast("long")).alias("provisional"),
        F.sum(F.col("supplemental").cast("long")).alias("supplemental"),
        F.max(F.col("election")).alias("lastElection"),
    )
    dfSummary = dfSummary.withColumn(
        "inPerson",
        F.col("totalElections") - F.col("absentee") - F.col("provisional") - F.col("supplemental")
    ).cache()

    dfSummary.filter(dfSummary["lastElection"] > "2024-01-01").show()
    dfSummary.agg(F.mean(F.col("totalElections")).alias("totalElections")).show()


def search_voter(last_name, first_name, city):
    dfVoterInfoFromAbsentee = ps.read_parquet("data/votehistory/dataVoters.parquet", index_col="id")
    result = dfVoterInfoFromAbsentee[
        (dfVoterInfoFromAbsentee["lastName"] == last_name) &
        (dfVoterInfoFromAbsentee["firstName"] == first_name) &
        (dfVoterInfoFromAbsentee["city"] == city)
    ]
    print(result.head(10))


def pull_election_history(spark=None):
    dfVoterHistory = spark.read.option("mergeSchema", "true").parquet("data/votehistory/data.parquet").filter(F.col("election").isNotNull())
    dfVoterElectionTypes = spark.read.options(header=True, delimiter=",").csv("data/votehistory/codes.txt")

    dfCodes = dfVoterElectionTypes.withColumn("electionType", F.col("electionType").cast(IntegerType()))

    has_et = "Election Type" in dfVoterHistory.columns
    has_etd = "Election Type Description" in dfVoterHistory.columns

    et_col = F.min(F.col("Election Type")).cast(IntegerType()) if has_et else F.lit(None).cast(IntegerType())
    etd_col = F.min(F.col("Election Type Description")) if has_etd else F.lit(None)

    # Aggregate by election date first across voter records
    votersByElection = dfVoterHistory.groupBy("election").agg(
        F.count("id").alias("voters"),
        et_col.alias("raw_electionType"),
        etd_col.alias("raw_electionTypeDesc"),
    )

    # Post-aggregation coercion to common electionType
    desc_to_code = F.when(F.trim(F.col("raw_electionTypeDesc")) == "GENERAL PRIMARY", 1) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "GENERAL PRIMARY RUNOFF", 2) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "GENERAL", 3) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "GENERAL ELECTION RUNOFF", 4) \
        .when(F.trim(F.col("raw_electionTypeDesc")).isin("SPECIAL ELECTION", "SPECIAL PRIMARY"), 5) \
        .when(F.trim(F.col("raw_electionTypeDesc")).isin("SPECIAL RUNOFF", "SPECIAL ELECTION RUNOFF", "SPECIAL PRIMARY RUNOFF"), 6) \
        .when(F.regexp_replace(F.trim(F.col("raw_electionTypeDesc")), "[- ]", "") == "NONPARTISAN", 7) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "SPECIAL/NON-PARTISAN", 8) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "RECALL", 9) \
        .when(F.trim(F.col("raw_electionTypeDesc")) == "PPP", 10)

    votersByElection = votersByElection.withColumn(
        "electionType",
        F.coalesce(F.col("raw_electionType"), desc_to_code)
    )

    votersByElection = votersByElection.join(dfCodes, "electionType", how="left")

    votersByElection = votersByElection.withColumn("id", F.col("election").cast("string")) \
                                       .withColumn("name", F.col("election").cast("string"))

    dfStandard = votersByElection.select("id", "voters", "electionType", "name", "electionTypeName")
    dfStandard.write.mode("overwrite").json("./data/voterHistory/elections.json")

    # Also emit one JSON file per election (replaces legacy splitVoterHistoryElections.js)
    out_dir = "./data/voterHistory/elections"
    os.makedirs(out_dir, exist_ok=True)
    rows = dfStandard.select("id", "electionTypeName", "voters").collect()
    for row in rows:
        if not row["id"]:
            continue
        payload = {
            "id": row["id"],
            "electionTypeName": row["electionTypeName"],
            "voters": row["voters"],
        }
        with open(os.path.join(out_dir, f"{row['id']}.json"), "w", encoding="utf-8") as f:
            json.dump(payload, f)
    print(f"Wrote {len(rows)} election JSON files to {out_dir}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote voter-history process",
        description="Run PySpark voter history processing stages.",
    )
    sub = parser.add_subparsers(dest="stage", required=True)

    p_prof = sub.add_parser("build-profiles", help="Build voter profiles from absentee CSVs")
    p_prof.add_argument("--incremental", action="store_true", help="Only process elections marked voterHistoryNew")

    sub.add_parser("load-pre2023", help="Load pre-2023 fixed-width voter history CSVs to Parquet")
    sub.add_parser("load-2023", help="Load 2023+ voter history CSVs to Parquet")
    sub.add_parser("clean-profiles", help="Apply Tier 1-3 normalization & overrides to voter profiles")
    sub.add_parser("build-counties", help="Build per-county JSON city lists")

    p_hist = sub.add_parser("build-history", help="Build gzipped DynamoDB JSON exports")
    p_hist.add_argument("--raw", action="store_true", help="Use uncleaned dataVoters.parquet instead of cleaned")

    sub.add_parser("pull-elections", help="Aggregate voter counts per election and write per-election JSON files")
    sub.add_parser("summarize", help="Print voter history summary statistics")

    p_search = sub.add_parser("search", help="Search voter profiles by name and city")
    p_search.add_argument("--last-name", required=True)
    p_search.add_argument("--first-name", required=True)
    p_search.add_argument("--city", required=True)

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.stage == "search":
        search_voter(args.last_name, args.first_name, args.city)
        return

    spark = create_spark_session()
    if args.stage == "build-profiles":
        build_voter_profiles_from_absentee(spark, incremental=args.incremental)
    elif args.stage == "load-pre2023":
        load_voter_history_pre2023_to_parquet(spark)
    elif args.stage == "load-2023":
        load_voter_history_2023_to_parquet(spark)
    elif args.stage == "clean-profiles":
        clean_voter_profiles(spark)
    elif args.stage == "build-counties":
        build_counties_json(spark)
    elif args.stage == "build-history":
        build_voter_history(spark, use_clean=not args.raw)
    elif args.stage == "pull-elections":
        pull_election_history(spark)
    elif args.stage == "summarize":
        summarize_voter_history(spark)


if __name__ == "__main__":
    main()
