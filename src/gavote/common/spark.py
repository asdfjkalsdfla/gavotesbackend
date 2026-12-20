"""Shared PySpark session, crosswalk, and summary export helpers."""

from __future__ import annotations

import os
import sys
from collections.abc import Sequence

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession


def create_spark_session(
    app_name: str = "GAVotesVisual",
    master: str = "local",
    *,
    driver_memory: str | None = None,
    executor_memory: str | None = None,
    max_result_size: str | None = None,
    bind_localhost: bool = False,
) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = SparkSession.builder.master(master).appName(app_name)
    if bind_localhost:
        builder = builder.config("spark.driver.bindAddress", "127.0.0.1").config(
            "spark.driver.host", "127.0.0.1"
        )
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)
    if executor_memory:
        builder = builder.config("spark.executor.memory", executor_memory)
    if max_result_size:
        builder = builder.config("spark.driver.maxResultSize", max_result_size)
    return builder.getOrCreate()


def format_level_name(level: Sequence[str]) -> str:
    if len(level) > 0:
        return "_".join(level).replace(" ", "-").lower()
    return "statewide"


def apply_precinct_crosswalk(
    spark: SparkSession,
    df: DataFrame,
    crosswalk_file: str,
    *,
    keep_cols: Sequence[str],
    weighted_cols: Sequence[str],
) -> DataFrame:
    """Reallocate vote counts from historical shapefile precincts to target precincts."""
    df_crosswalk = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(crosswalk_file)
        .select(
            F.upper(F.trim(F.col("county"))).alias("county"),
            F.upper(F.trim(F.col("source_precinct"))).alias("source_precinct"),
            F.upper(F.trim(F.col("target_precinct"))).alias("target_precinct"),
            F.col("weight").cast("double").alias("weight"),
        )
    )
    weight = F.coalesce(df_crosswalk["weight"], F.lit(1.0))
    select_exprs = [df[col] for col in keep_cols]
    select_exprs.append(F.coalesce(df_crosswalk["target_precinct"], df["precinct"]).alias("precinct"))
    select_exprs.extend((df[col] * weight).alias(col) for col in weighted_cols)

    return df.join(
        df_crosswalk,
        (df["county"] == df_crosswalk["county"]) & (df["precinct"] == df_crosswalk["source_precinct"]),
        how="left",
    ).select(*select_exprs)


def export_summaries_as_json(summaries: dict[str, DataFrame], output_dir: str) -> None:
    """Export each summarized DataFrame as a single JSON array text file."""
    for summary_name, df in summaries.items():
        (
            df.coalesce(1)
            .select(F.to_json(F.struct(*df.columns)).alias("json"))
            .groupBy(F.spark_partition_id())
            .agg(F.collect_list("json").alias("json_list"))
            .select(F.col("json_list").cast("string"))
            .write.mode("overwrite")
            .text(os.path.join(output_dir, f"{summary_name}.json"))
        )
