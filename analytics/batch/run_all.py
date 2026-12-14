import argparse
from batch.b0_clean_power import run_b0
from batch.b1_expand_stations import run_b1
from batch.b2_daily_seasonal import run_b2
from batch.b3_season_vs_normal import run_b3
from batch.b4_trends import run_b4
from batch.b5_pds_eval import run_b5


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full Mawsim batch pipeline (B0 -> B5).")
    parser.add_argument("--input", default=None, help="Raw POWER parquet file or directory")
    parser.add_argument("--seasons", default="2001-02:2024-25", help="Season range for trends")
    parser.add_argument("--skip-mongo", action="store_true", help="Skip MongoDB upserts")
    args = parser.parse_args()

    run_b0(input_path=args.input)
    run_b1()
    run_b2()
    run_b3(skip_mongo=args.skip_mongo)
    run_b4(seasons_range=args.seasons, skip_mongo=args.skip_mongo)
    run_b5(skip_mongo=args.skip_mongo)


if __name__ == "__main__":
    main()