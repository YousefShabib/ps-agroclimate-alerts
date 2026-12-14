import argparse
import math
from itertools import combinations
from statistics import median
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    upsert_to_mongo,
)

TREND_METRICS = [
    "frost_hours",
    "heat_hours",
    "season_rain_mm",
    "sowing_open_doy",
    "longest_dry_spell",
]


def mann_kendall_theil_sen(series: list[tuple[str, float]]) -> dict:
    """Compute Mann-Kendall (S, Z, two-sided p) and Theil-Sen slope per decade."""
    # Filter out None values while preserving chronological season order
    clean = [(s, float(v)) for s, v in sorted(series, key=lambda x: x[0]) if v is not None]
    n = len(clean)
    series_docs = [{"season": s, "value": round(v, 3)} for s, v in clean]

    if n < 3:
        return {
            "n_seasons": n,
            "mk_s": 0,
            "mk_z": 0.0,
            "mk_p": 1.0,
            "sen_slope_per_decade": 0.0,
            "series": series_docs,
        }

    vals = [v for _, v in clean]
    # Mann-Kendall S and pairwise slopes
    s_stat = 0
    slopes = []
    for i, j in combinations(range(n), 2):
        diff = vals[j] - vals[i]
        if diff > 0:
            s_stat += 1
        elif diff < 0:
            s_stat -= 1
        slopes.append(diff / (j - i))

    # Tie-corrected variance
    counts: dict[float, int] = {}
    for v in vals:
        counts[v] = counts.get(v, 0) + 1
    tie_term = sum(t * (t - 1) * (2 * t + 5) for t in counts.values() if t > 1)
    var_s = (n * (n - 1) * (2 * n + 5) - tie_term) / 18.0

    if var_s <= 0:
        z_stat = 0.0
    elif s_stat > 0:
        z_stat = (s_stat - 1.0) / math.sqrt(var_s)
    elif s_stat < 0:
        z_stat = (s_stat + 1.0) / math.sqrt(var_s)
    else:
        z_stat = 0.0

    # Two-sided p-value from standard normal survival function: 2 * (1 - Phi(|Z|)) = erfc(|Z| / sqrt(2))
    p_val = math.erfc(abs(z_stat) / math.sqrt(2.0))
    sen_decade = median(slopes) * 10.0 if slopes else 0.0

    return {
        "n_seasons": n,
        "mk_s": int(s_stat),
        "mk_z": round(z_stat, 4),
        "mk_p": round(p_val, 6),
        "sen_slope_per_decade": round(sen_decade, 4),
        "series": series_docs,
    }


def run_b4(
    b2_dir: str | None = None,
    output_dir: str | None = None,
    seasons_range: str | None = None,
    skip_mongo: bool = False,
) -> None:
    paths = get_repo_paths()
    if b2_dir is None:
        b2_dir = str(paths["data_out"])
    if output_dir is None:
        output_dir = str(paths["data_out"])

    start_season, end_season = None, None
    if seasons_range and ":" in seasons_range:
        start_season, end_season = seasons_range.split(":", 1)

    spark = get_spark("Mawsim-B4-Trends")
    df_gov = spark.read.parquet(f"{b2_dir}/b2_gov_season")
    df_st = spark.read.parquet(f"{b2_dir}/b2_station_season")

    if start_season and end_season:
        df_gov_filtered = df_gov.filter((df_gov.season >= start_season) & (df_gov.season <= end_season))
        if not df_gov_filtered.rdd.isEmpty():
            df_gov = df_gov_filtered
            df_st = df_st.filter((df_st.season >= start_season) & (df_st.season <= end_season))

    gov_rows = df_gov.collect()
    st_rows = df_st.collect()
    spark.stop()

    # Group rows by (scope, scope_id)
    grouped: dict[tuple[str, str], list] = {}
    for r in gov_rows:
        grouped.setdefault(("gov", r["gov_code"]), []).append(r)
    for r in st_rows:
        grouped.setdefault(("station", r["station_id"]), []).append(r)

    docs = []
    for (scope, scope_id), rows in sorted(grouped.items()):
        for metric in TREND_METRICS:
            series = [(r["season"], r[metric]) for r in rows]
            stats = mann_kendall_theil_sen(series)
            docs.append({
                "_id": f"{scope}|{scope_id}|{metric}",
                "scope": scope,
                "scope_id": scope_id,
                "metric": metric,
                **stats,
            })

    import json
    from pathlib import Path
    out_file = Path(output_dir) / "b4_trends.jsonl"
    with open(out_file, "w", encoding="utf-8") as f:
        for d in docs:
            f.write(json.dumps(d) + "\n")

    gov_docs = [d for d in docs if d["scope"] == "gov"]
    print(f"[B4] Computed {len(docs):,} trend documents ({len(gov_docs)} governorate, {len(docs) - len(gov_docs)} station) -> {out_file}")
    for sample in gov_docs[:5]:
        print(f"  {sample['_id']}: n={sample['n_seasons']}, S={sample['mk_s']}, Z={sample['mk_z']}, p={sample['mk_p']}, slope/dec={sample['sen_slope_per_decade']}")

    upsert_to_mongo("trends", docs, skip_mongo=skip_mongo)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B4: Mann-Kendall & Theil-Sen climate trend analysis.")
    parser.add_argument("--b2-dir", default=None, help="Directory containing B2 parquet outputs")
    parser.add_argument("--output-dir", default=None, help="Output directory")
    parser.add_argument("--seasons", default="2001-02:2024-25", help="Season range e.g. 2001-02:2024-25")
    parser.add_argument("--skip-mongo", action="store_true", help="Skip MongoDB upsert")
    args = parser.parse_args()
    run_b4(args.b2_dir, args.output_dir, args.seasons, args.skip_mongo)