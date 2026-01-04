from supabase import create_client
import os
from dotenv import load_dotenv
import io

load_dotenv()

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_SERVICE_KEY = os.getenv("SUPABASE_SERVICE_KEY")


def get_supabase():
    """Return Supabase client using service role key."""
    return create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY)


def upload_file_to_supabase(local_path, storage_path):
    supabase = get_supabase()

    # Delete existing file (ignore errors)
    try:
        supabase.storage.from_("data_lake").remove([storage_path])
    except Exception:
        pass

    # Upload file
    with open(local_path, "rb") as f:
        supabase.storage.from_("data_lake").upload(storage_path, f)

    print(f"Uploaded to Supabase → data_lake/{storage_path}")


def download_parquet_from_supabase(bucket_name, file_path):
    """
    Download parquet file from Supabase Storage and return as BytesIO buffer.
    """
    supabase = get_supabase()

    response = supabase.storage.from_(bucket_name).download(file_path)

    if response is None:
        raise Exception(f"Failed to download file: {bucket_name}/{file_path}")

    return io.BytesIO(response)


def list_landing_files(bucket_name="data_lake", prefix="landing"):
    """
    List parquet files in Supabase landing folder.

    Returns:
        set[str] → {'PCEValues.parquet', 'GDP(2000-22).parquet', ...}
    """
    supabase = get_supabase()

    files = supabase.storage.from_(bucket_name).list(prefix)

    return {
        f["name"]
        for f in files
        if f.get("name", "").lower().endswith(".parquet")
    }

