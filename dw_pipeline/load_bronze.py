import pandas as pd
import psycopg2
import os
import sys
from dotenv import load_dotenv
from supabase_utils import download_parquet_from_supabase

load_dotenv()

PG_CONN = os.getenv("POSTGRES_CONNECTION_STRING")
if not PG_CONN:
    raise RuntimeError("POSTGRES_CONNECTION_STRING not set")

# ---------------------------------------------------------
# FLAGS
# ---------------------------------------------------------
RECREATE = "--recreate" in sys.argv

# ---------------------------------------------------------
# MAIN LOADER FUNCTION
# ---------------------------------------------------------
def load_parquet_to_bronze(dataset_code, supabase_file_path):
    """
    Load a parquet file from Supabase Storage → Bronze relational table.

    - Default: append into existing Bronze table
    - --recreate: drop & recreate Bronze table (explicit only)
    """

    print("\n==============================")
    print(f"BRONZE LOAD STARTED: {dataset_code}")
    print("==============================")

    conn = psycopg2.connect(PG_CONN)
    cur = conn.cursor()

    # -----------------------------------------------------
    # 1. Get bronze table metadata
    # -----------------------------------------------------
    cur.execute("""
        SELECT t.schema_name, t.table_name
        FROM meta.tables t
        JOIN meta.dataset d ON d.dataset_id = t.dataset_id
        WHERE d.dataset_code = %s
          AND t.layer = 'bronze'
          AND t.is_active = TRUE;
    """, (dataset_code,))

    result = cur.fetchone()
    if not result:
        raise Exception(f"No bronze table configured for dataset: {dataset_code}")

    schema_name, table_name = result
    full_table = f"{schema_name}.{table_name}"

    print(f"→ Bronze target table: {full_table}")

    # -----------------------------------------------------
    # 2. Download parquet file from Supabase
    # -----------------------------------------------------
    print(f"→ Downloading parquet from: {supabase_file_path}")
    buffer = download_parquet_from_supabase("data_lake", supabase_file_path)

    # -----------------------------------------------------
    # 3. Load parquet into DataFrame
    # -----------------------------------------------------
    df = pd.read_parquet(buffer)
    print(f"✓ DataFrame loaded: {len(df)} rows, {len(df.columns)} columns")

    # -----------------------------------------------------
    # 4. Recreate table if explicitly requested
    # -----------------------------------------------------
    if RECREATE:
        print("⚠️  RECREATE MODE ENABLED — Dropping existing Bronze table")
        cur.execute(f"DROP TABLE IF EXISTS {full_table};")

    # -----------------------------------------------------
    # 5. Create Bronze table from parquet schema
    # -----------------------------------------------------
    create_sql = generate_create_table_sql(schema_name, table_name, df)
    cur.execute(create_sql)
    print(f"✓ Table ensured: {full_table}")

    # -----------------------------------------------------
    # 6. Insert rows (quoted column names)
    # -----------------------------------------------------
    columns = df.columns.tolist()
    quoted_cols = [f"\"{c}\"" for c in columns]

    insert_sql = f"""
        INSERT INTO {full_table} ({','.join(quoted_cols)})
        VALUES ({','.join(['%s'] * len(columns))});
    """

    print(f"→ Inserting {len(df)} rows...")

    for row in df.itertuples(index=False, name=None):
        cur.execute(insert_sql, row)

    conn.commit()

    print(f"✓ Bronze load completed: {full_table}")
    print("====================================\n")

    cur.close()
    conn.close()

# ---------------------------------------------------------
# CREATE TABLE SQL GENERATOR
# ---------------------------------------------------------
def generate_create_table_sql(schema, table, df):
    """
    Generate CREATE TABLE SQL based on DataFrame schema.
    Column names are quoted to handle spaces/special chars.
    """

    col_defs = []

    for col, dtype in df.dtypes.items():
        dtype = str(dtype)

        if "int" in dtype:
            sql_type = "BIGINT"
        elif "float" in dtype:
            sql_type = "NUMERIC"
        elif "datetime" in dtype:
            sql_type = "TIMESTAMP"
        else:
            sql_type = "TEXT"

        col_defs.append(f"\"{col}\" {sql_type}")

    columns_sql = ",\n".join(col_defs)

    return f"""
        CREATE SCHEMA IF NOT EXISTS {schema};

        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            {columns_sql}
        );
    """

# ---------------------------------------------------------
# CLI ENTRY
# ---------------------------------------------------------
if __name__ == "__main__":

    if len(sys.argv) < 3:
        print("""
Invalid command.

Usage:
  python load_bronze.py <dataset_code> <supabase_parquet_path> [--recreate]

Examples:
  python load_bronze.py PCEValues landing/PCEValues.parquet
  python load_bronze.py PCEValues landing/PCEValues.parquet --recreate
""")
        sys.exit(1)

    dataset_code = sys.argv[1]
    parquet_path = sys.argv[2]

    load_parquet_to_bronze(dataset_code, parquet_path)
