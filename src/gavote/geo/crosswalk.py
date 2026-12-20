#!/usr/bin/env python3
"""
Generate population-density-weighted spatial crosswalks between Georgia precinct
shapefiles (source year -> target year) using 2020 US Census tabulation blocks
and DuckDB Spatial.

Georgia precinct shapefiles are obtained from the Georgia General Assembly
Legislative and Congressional Reapportionment Office:
  https://www.legis.ga.gov/joint-office/reapportionment

Output CSV columns:
  county,source_precinct,target_precinct,weight,method,pop_overlap
"""

import argparse
import os

import duckdb


def load_spatial(con: duckdb.DuckDBPyConnection, ext_dir: str) -> None:
    if os.path.isdir(ext_dir):
        con.execute(f"SET extension_directory='{ext_dir}';")
    con.execute("LOAD spatial;")


def build_crosswalk(
    con: duckdb.DuckDBPyConnection,
    source_year: str,
    target_year: str,
    source_path: str,
    target_path: str,
    census_blocks_path: str,
    out_path: str,
    min_weight: float = 0.005,
) -> dict:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    # Load and union source & target precinct geometries by (county, precinct)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE src_precincts AS
        SELECT
            UPPER(TRIM(CAST(CTYNAME AS VARCHAR))) AS county,
            UPPER(TRIM(CAST(PRECINCT_I AS VARCHAR))) AS precinct,
            LPAD(TRIM(CAST(ANY_VALUE(FIPS2) AS VARCHAR)), 3, '0') AS county_fips,
            ST_MakeValid(ST_Union_Agg(ST_MakeValid(geom))) AS geom
        FROM ST_Read('{source_path}')
        WHERE CTYNAME IS NOT NULL
          AND PRECINCT_I IS NOT NULL
          AND TRIM(CAST(CTYNAME AS VARCHAR)) <> ''
          AND TRIM(CAST(PRECINCT_I AS VARCHAR)) <> ''
        GROUP BY 1, 2;
        """
    )

    con.execute(
        f"""
        CREATE OR REPLACE TABLE tgt_precincts AS
        SELECT
            UPPER(TRIM(CAST(CTYNAME AS VARCHAR))) AS county,
            UPPER(TRIM(CAST(PRECINCT_I AS VARCHAR))) AS precinct,
            LPAD(TRIM(CAST(ANY_VALUE(FIPS2) AS VARCHAR)), 3, '0') AS county_fips,
            ST_MakeValid(ST_Union_Agg(ST_MakeValid(geom))) AS geom
        FROM ST_Read('{target_path}')
        WHERE CTYNAME IS NOT NULL
          AND PRECINCT_I IS NOT NULL
          AND TRIM(CAST(CTYNAME AS VARCHAR)) <> ''
          AND TRIM(CAST(PRECINCT_I AS VARCHAR)) <> ''
        GROUP BY 1, 2;
        """
    )

    # Load populated 2020 Census block interior points once per connection
    table_exists = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'census_block_pts'"
    ).fetchone()[0]
    if not table_exists:
        con.execute(
            f"""
            CREATE TABLE census_block_pts AS
            SELECT
                GEOID20 AS geoid,
                LPAD(TRIM(CAST(COUNTYFP20 AS VARCHAR)), 3, '0') AS county_fips,
                CAST(POP20 AS DOUBLE) AS pop20,
                ST_Point(CAST(INTPTLON20 AS DOUBLE), CAST(INTPTLAT20 AS DOUBLE)) AS pt
            FROM ST_Read('{census_blocks_path}')
            WHERE POP20 > 0;
            """
        )

    # 1. Assign each populated Census block to its containing source precinct (same county)
    con.execute(
        """
        CREATE OR REPLACE TABLE block_src AS
        SELECT
            b.geoid,
            b.county_fips,
            b.pop20,
            b.pt,
            s.county,
            s.precinct AS source_precinct
        FROM census_block_pts b
        JOIN src_precincts s
          ON b.county_fips = s.county_fips
         AND ST_Covers(s.geom, b.pt);
        """
    )

    # 2. Assign those blocks to their containing target precinct (same county)
    con.execute(
        """
        CREATE OR REPLACE TABLE pop_overlaps AS
        SELECT
            bs.county,
            bs.source_precinct,
            t.precinct AS target_precinct,
            SUM(bs.pop20) AS pop_overlap
        FROM block_src bs
        JOIN tgt_precincts t
          ON bs.county = t.county
         AND ST_Covers(t.geom, bs.pt)
        GROUP BY 1, 2, 3;
        """
    )

    # 3. Identify source precincts that got 0 matched Census population -> equal-area fallback in EPSG:5070
    con.execute(
        """
        CREATE OR REPLACE TABLE zero_pop_sources AS
        SELECT s.county, s.precinct AS source_precinct, s.geom
        FROM src_precincts s
        LEFT JOIN (
            SELECT DISTINCT county, source_precinct FROM pop_overlaps
        ) p
          ON s.county = p.county AND s.precinct = p.source_precinct
        WHERE p.source_precinct IS NULL;
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TABLE area_overlaps AS
        SELECT
            z.county,
            z.source_precinct,
            t.precinct AS target_precinct,
            ST_Area(
                ST_Intersection(
                    ST_Transform(z.geom, 'EPSG:4269', 'EPSG:5070', always_xy := true),
                    ST_Transform(t.geom, 'EPSG:4269', 'EPSG:5070', always_xy := true)
                )
            ) AS area_overlap
        FROM zero_pop_sources z
        JOIN tgt_precincts t
          ON z.county = t.county
         AND ST_Intersects(z.geom, t.geom)
        WHERE ST_Area(
                ST_Intersection(
                    ST_Transform(z.geom, 'EPSG:4269', 'EPSG:5070', always_xy := true),
                    ST_Transform(t.geom, 'EPSG:4269', 'EPSG:5070', always_xy := true)
                )
            ) > 0;
        """
    )

    # 4. Combine pop_block + area_fallback, compute raw weights, filter slivers, renormalize to 1.0
    con.execute(
        f"""
        CREATE OR REPLACE TABLE crosswalk_final AS
        WITH combined AS (
            SELECT
                county,
                source_precinct,
                target_precinct,
                pop_overlap AS raw_val,
                'pop_block' AS method,
                CAST(pop_overlap AS BIGINT) AS pop_overlap
            FROM pop_overlaps
            UNION ALL
            SELECT
                county,
                source_precinct,
                target_precinct,
                area_overlap AS raw_val,
                'area_fallback' AS method,
                0::BIGINT AS pop_overlap
            FROM area_overlaps
        ),
        with_raw_weight AS (
            SELECT
                county,
                source_precinct,
                target_precinct,
                method,
                pop_overlap,
                raw_val / SUM(raw_val) OVER (PARTITION BY county, source_precinct) AS raw_weight,
                ROW_NUMBER() OVER (PARTITION BY county, source_precinct ORDER BY raw_val DESC, target_precinct ASC) AS rn
            FROM combined
        ),
        trimmed AS (
            SELECT *
            FROM with_raw_weight
            WHERE raw_weight >= {min_weight} OR rn = 1
        )
        SELECT
            county,
            source_precinct,
            target_precinct,
            ROUND(raw_weight / SUM(raw_weight) OVER (PARTITION BY county, source_precinct), 10) AS weight,
            method,
            pop_overlap
        FROM trimmed
        ORDER BY county, source_precinct, weight DESC, target_precinct;
        """
    )

    # Check if any source precinct still has no target match (nearest fallback within county)
    unmatched_cnt = con.execute(
        """
        SELECT COUNT(*)
        FROM src_precincts s
        LEFT JOIN (SELECT DISTINCT county, source_precinct FROM crosswalk_final) c
          ON s.county = c.county AND s.precinct = c.source_precinct
        WHERE c.source_precinct IS NULL
        """
    ).fetchone()[0]

    if unmatched_cnt > 0:
        con.execute(
            """
            INSERT INTO crosswalk_final
            WITH missing AS (
                SELECT s.county, s.precinct AS source_precinct, s.geom
                FROM src_precincts s
                LEFT JOIN (SELECT DISTINCT county, source_precinct FROM crosswalk_final) c
                  ON s.county = c.county AND s.precinct = c.source_precinct
                WHERE c.source_precinct IS NULL
            ),
            nearest AS (
                SELECT
                    m.county,
                    m.source_precinct,
                    t.precinct AS target_precinct,
                    ROW_NUMBER() OVER (
                        PARTITION BY m.county, m.source_precinct
                        ORDER BY ST_Distance(m.geom, t.geom) ASC
                    ) AS rn
                FROM missing m
                JOIN tgt_precincts t ON m.county = t.county
            )
            SELECT county, source_precinct, target_precinct, 1.0 AS weight, 'nearest_fallback' AS method, 0::BIGINT AS pop_overlap
            FROM nearest
            WHERE rn = 1;
            """
        )

    # Ensure exact sum == 1.0 per source precinct after rounding by adjusting the top-weight row
    con.execute(
        """
        CREATE OR REPLACE TABLE crosswalk_exact AS
        WITH ranked AS (
            SELECT
                county,
                source_precinct,
                target_precinct,
                weight,
                method,
                pop_overlap,
                SUM(weight) OVER (PARTITION BY county, source_precinct) AS weight_sum,
                ROW_NUMBER() OVER (PARTITION BY county, source_precinct ORDER BY weight DESC, target_precinct ASC) AS rn
            FROM crosswalk_final
        )
        SELECT
            county,
            source_precinct,
            target_precinct,
            CASE WHEN rn = 1 THEN ROUND(weight + (1.0 - weight_sum), 10) ELSE weight END AS weight,
            method,
            pop_overlap
        FROM ranked
        ORDER BY county, source_precinct, weight DESC, target_precinct;
        """
    )

    con.execute(
        f"COPY crosswalk_exact TO '{out_path}' (HEADER, DELIMITER ',');"
    )

    stats = con.execute(
        """
        WITH per_src AS (
            SELECT
                county,
                source_precinct,
                COUNT(*) AS n_targets,
                MAX(weight) AS max_w,
                SUM(weight) AS sum_w,
                ANY_VALUE(method) AS method,
                SUM(pop_overlap) AS src_pop
            FROM crosswalk_exact
            GROUP BY 1, 2
        )
        SELECT
            (SELECT COUNT(*) FROM src_precincts) AS total_src,
            COUNT(*) AS mapped_src,
            COUNT(*) FILTER (WHERE n_targets = 1) AS one_to_one,
            COUNT(*) FILTER (WHERE n_targets > 1) AS split_src,
            COUNT(*) FILTER (WHERE method = 'pop_block') AS pop_block_cnt,
            COUNT(*) FILTER (WHERE method = 'area_fallback') AS area_fallback_cnt,
            COUNT(*) FILTER (WHERE method = 'nearest_fallback') AS nearest_fallback_cnt,
            (SELECT COUNT(*) FROM crosswalk_exact) AS total_rows,
            SUM(src_pop) AS total_pop_mapped,
            (SELECT SUM(pop20) FROM census_block_pts) AS total_ga_pop,
            MAX(ABS(sum_w - 1.0)) AS max_weight_err
        FROM per_src;
        """
    ).fetchone()

    return {
        "source_year": source_year,
        "target_year": target_year,
        "out_path": out_path,
        "total_src": stats[0],
        "mapped_src": stats[1],
        "one_to_one": stats[2],
        "split_src": stats[3],
        "pop_block_cnt": stats[4],
        "area_fallback_cnt": stats[5],
        "nearest_fallback_cnt": stats[6],
        "total_rows": stats[7],
        "total_pop_mapped": int(stats[8] or 0),
        "total_ga_pop": int(stats[9] or 0),
        "max_weight_err": float(stats[10] or 0.0),
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Generate population-weighted spatial crosswalks between GA precinct shapefiles."
    )
    parser.add_argument(
        "--sourceYears",
        nargs="+",
        default=["2016", "2018", "2020", "2022"],
        help="Source shapefile year(s) to map from",
    )
    parser.add_argument(
        "--targetYear",
        default="2024",
        help="Target shapefile year to map to",
    )
    parser.add_argument(
        "--precinctsDir",
        default="data/geojson/precincts",
        help="Base directory containing <year>/GA_precincts_<year>.json",
    )
    parser.add_argument(
        "--censusBlocks",
        default="data/geojson/census/tl_2023_13_tabblock20.shp",
        help="Path to Georgia 2020 Census tabulation blocks shapefile",
    )
    parser.add_argument(
        "--outDir",
        default="data/geojson/precincts/crosswalks",
        help="Output directory for crosswalk CSV files",
    )
    parser.add_argument(
        "--minWeight",
        type=float,
        default=0.005,
        help="Minimum overlap fraction to retain before renormalizing (default 0.005 = 0.5%%)",
    )
    parser.add_argument(
        "--extDir",
        default=".duckdb_extensions",
        help="Local DuckDB extensions directory",
    )
    args = parser.parse_args(argv)

    con = duckdb.connect()
    load_spatial(con, args.extDir)

    target_path = os.path.join(
        args.precinctsDir, args.targetYear, f"GA_precincts_{args.targetYear}.json"
    )
    if not os.path.isfile(target_path):
        raise FileNotFoundError(f"Target GeoJSON not found: {target_path}")
    if not os.path.isfile(args.censusBlocks):
        raise FileNotFoundError(f"Census blocks shapefile not found: {args.censusBlocks}")

    for src_yr in args.sourceYears:
        source_path = os.path.join(
            args.precinctsDir, src_yr, f"GA_precincts_{src_yr}.json"
        )
        if not os.path.isfile(source_path):
            raise FileNotFoundError(f"Source GeoJSON not found: {source_path}")
        out_path = os.path.join(
            args.outDir, f"crosswalk_{src_yr}_to_{args.targetYear}.csv"
        )
        stats = build_crosswalk(
            con=con,
            source_year=src_yr,
            target_year=args.targetYear,
            source_path=source_path,
            target_path=target_path,
            census_blocks_path=args.censusBlocks,
            out_path=out_path,
            min_weight=args.minWeight,
        )
        pop_pct = 100.0 * stats["total_pop_mapped"] / stats["total_ga_pop"]
        print(
            f"{src_yr} -> {args.targetYear}: "
            f"{stats['mapped_src']}/{stats['total_src']} source precincts mapped "
            f"({stats['one_to_one']} 1:1, {stats['split_src']} split -> {stats['total_rows']} rows) | "
            f"method: {stats['pop_block_cnt']} pop_block, {stats['area_fallback_cnt']} area_fallback, {stats['nearest_fallback_cnt']} nearest | "
            f"GA pop covered: {stats['total_pop_mapped']:,}/{stats['total_ga_pop']:,} ({pop_pct:.2f}%) | "
            f"max weight err: {stats['max_weight_err']:.1e} -> {out_path}"
        )


if __name__ == "__main__":
    main()
