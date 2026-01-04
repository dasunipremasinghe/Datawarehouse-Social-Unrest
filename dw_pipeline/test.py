from supabase_utils import download_parquet_from_supabase

buf = download_parquet_from_supabase("data_lake", "landing/PCEValues.parquet")
print("Downloaded bytes =", len(buf.read()))
