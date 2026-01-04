import subprocess
import sys
import os
from pathlib import Path
from datetime import datetime
import argparse

import psycopg2
from dotenv import load_dotenv

from supabase_utils import list_landing_files

# ---------------------------------------------------------
# ENV SETUP
# ---------------------------------------------------------
load_dotenv()

PYTHON = sys.executable
BASE_DIR = Path(__file__).resolve().parent

POSTGRES_CONN = os.getenv("POSTGRES_CONNECTION_STRING")
if not POSTGRES_CONN:
    raise RuntimeError("POSTGRES_CONNECTION_STRING is not set")

# ---------------------------------------------------------
# ARGUMENTS (RUN MODES)
# ---------------------------------------------------------
parser = argparse.ArgumentParser(description="DW Pipeline Orchestrator")

parser.add_argument(
    "--mode",
    choices=["incremental", "rebuild_bronze", "rebuild_all"],
    default="incremental",
    help="Execution mode (default: incremental)"
)

args = parser.parse_args()
MODE = args.mode

# ---------------------------------------------------------
# DB CONNECTION
# ---------------------------------------------------------
def connect():
    return psycopg2.connect(POSTGRES_CONN)

# ---------------------------------------------------------
# SUBPROCESS RUNNER
# ---------------------------------------------------------
def run(cmd, label):
    print("\n" + "=" * 70)
    print(f"▶ {label}")
    print("=" * 70)

    start = datetime.now()

    process = subprocess.Popen(
        cmd,
        cwd=BASE_DIR,
        stdout=sys.stdout,
        stderr=sys.stderr,
    )

    exit_code = process.wait()
    duration = (datetime.now() - start).seconds

    if exit_code != 0:
        print(f"\n❌ FAILED → {label}")
        sys.exit(exit_code)

    print(f"\n✅ SUCCESS → {label} ({duration}s)")

# ---------------------------------------------------------
# MAIN PIPELINE
# ---------------------------------------------------------
def main():
    print("\n🚀 DATA WAREHOUSE PIPELINE STARTED")
    print(f"Mode: {MODE}")

    # -----------------------------------------------------
    # 1. Discover landing files
    # -----------------------------------------------------
    landing_files = list_landing_files()

    if not landing_files:
        raise RuntimeError("No parquet files found in Supabase landing")

    # -----------------------------------------------------
    # 2. Fetch datasets from metadata
    # -----------------------------------------------------
    conn = connect()
    cur = conn.cursor()

    cur.execute("""
        SELECT dataset_code, landing_file
        FROM meta.dataset
        WHERE is_active = true
          AND landing_file IS NOT NULL
          AND source_system <> 'DW'
        ORDER BY dataset_code;
    """)

    datasets = cur.fetchall()
    conn.close()

    print(f"Datasets discovered: {[d[0] for d in datasets]}")

    # -----------------------------------------------------
    # 3. Bronze + Silver per dataset
    # -----------------------------------------------------
    for dataset_code, landing_file in datasets:

        if landing_file not in landing_files:
            print(f"⚠️ Skipping {dataset_code} — {landing_file} not found")
            continue

        parquet_path = f"landing/{landing_file}"

        # ---- BRONZE ----
        bronze_cmd = [PYTHON, "load_bronze.py", dataset_code, parquet_path]

        if MODE in ("rebuild_bronze", "rebuild_all"):
            bronze_cmd.append("--recreate")

        run(
            bronze_cmd,
            f"{dataset_code} → Bronze"
        )

        # ---- SILVER ----
        run(
            [PYTHON, "load_silver.py", dataset_code],
            f"{dataset_code} → Silver"
        )

    # -----------------------------------------------------
    # 4. GOLD (ONCE PER RUN)
    # -----------------------------------------------------
    if MODE in ("incremental", "rebuild_all"):
        run(
            [PYTHON, "load_gold.py"],
            "Gold Layer Build"
        )

    print("\n🎉 PIPELINE COMPLETED SUCCESSFULLY")

# ---------------------------------------------------------
if __name__ == "__main__":
    main()
