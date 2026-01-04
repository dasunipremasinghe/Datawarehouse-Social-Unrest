import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import os

from drive_utils import list_files_in_folder, download_file
from supabase_utils import upload_file_to_supabase


GOOGLE_RAW_FOLDER_ID = "1R7lfnbQgxSvDiE6BRJ1HfSSMbrQ26MLT"

LOCAL_RAW_FOLDER = "raw_excels"
TEMP_PARQUET_FOLDER = "temp_parquet"

SUPABASE_LANDING_PATH = "landing"


def ensure_local_folders():
    os.makedirs(LOCAL_RAW_FOLDER, exist_ok=True)
    os.makedirs(TEMP_PARQUET_FOLDER, exist_ok=True)


def load_raw_file(filepath: str) -> pd.DataFrame:
    """
    Automatically detect file type (xlsx/csv) and load into DataFrame.
    """
    ext = filepath.lower()

    if ext.endswith(".xlsx") or ext.endswith(".xls"):
        print("→ Loading Excel file")
        return pd.read_excel(filepath)

    elif ext.endswith(".csv"):
        print("→ Loading CSV file")
        return pd.read_csv(filepath)

    else:
        raise ValueError(f"Unsupported file type: {filepath}")


def convert_filename_to_parquet(original_name: str) -> str:
    """
    Replace .csv/.xlsx/.xls with .parquet for the output filename.
    """
    return (original_name
            .replace(".xlsx", ".parquet")
            .replace(".xls", ".parquet")
            .replace(".csv", ".parquet"))


def process_all_files():
    """Main pipeline: Download Excel/CSV → Parquet → Upload."""
    ensure_local_folders()

    files = list_files_in_folder(GOOGLE_RAW_FOLDER_ID)

    if not files:
        print("No files found in Google Drive.")
        return

    print(f"Found {len(files)} file(s) in Google Drive.")

    for file in files:
        file_id = file["id"]
        file_name = file["name"]

        print("\n---------------------------------")
        print(f"PROCESSING FILE: {file_name}")
        print("---------------------------------")

        # 1) Download
        local_path = download_file(
            file_id,
            LOCAL_RAW_FOLDER,
            file_name
        )

        # 2) Load CSV or Excel into DataFrame
        df = load_raw_file(local_path)

        # 3) Convert to Parquet
        parquet_name = convert_filename_to_parquet(file_name)
        local_parquet_path = f"{TEMP_PARQUET_FOLDER}/{parquet_name}"

        table = pa.Table.from_pandas(df)
        pq.write_table(table, local_parquet_path)

        print(f"Converted → {parquet_name}")

        # 4) Upload to Supabase landing zone
        supabase_path = f"{SUPABASE_LANDING_PATH}/{parquet_name}"
        upload_file_to_supabase(local_parquet_path, supabase_path)

        print(f"Uploaded to Supabase: {supabase_path}")

        # 5) Cleanup local parquet
        os.remove(local_parquet_path)

    print("\nALL FILES PROCESSED SUCCESSFULLY.\n")


if __name__ == "__main__":
    process_all_files()
