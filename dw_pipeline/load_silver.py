import psycopg2
import os
from dotenv import load_dotenv

load_dotenv()

PG_CONN = os.getenv("POSTGRES_CONNECTION_STRING")
if not PG_CONN:
    raise RuntimeError("POSTGRES_CONNECTION_STRING not set")


def load_silver(dataset_code: str):
    conn = psycopg2.connect(PG_CONN)
    cur = conn.cursor()

    print("\n====================================")
    print(f"SILVER LOAD STARTED → {dataset_code}")
    print("====================================")

    # -------------------------------------------------------
    # 1. Fetch Bronze table metadata
    # -------------------------------------------------------
    cur.execute("""
        SELECT t.table_id, t.schema_name, t.table_name
        FROM meta.tables t
        JOIN meta.dataset d ON d.dataset_id = t.dataset_id
        WHERE d.dataset_code = %s
          AND t.layer = 'bronze'
          AND t.is_active = TRUE;
    """, (dataset_code,))

    bronze = cur.fetchone()
    if not bronze:
        raise Exception("No bronze table metadata found.")

    bronze_table_id, bronze_schema, bronze_table = bronze
    bronze_full = f"{bronze_schema}.{bronze_table}"

    # -------------------------------------------------------
    # 2. Fetch Silver table metadata
    # -------------------------------------------------------
    cur.execute("""
        SELECT t.table_id, t.schema_name, t.table_name
        FROM meta.tables t
        JOIN meta.dataset d ON d.dataset_id = t.dataset_id
        WHERE d.dataset_code = %s
          AND t.layer = 'silver'
          AND t.is_active = TRUE;
    """, (dataset_code,))

    silver = cur.fetchone()
    if not silver:
        raise Exception("No silver table metadata found.")

    silver_table_id, silver_schema, silver_table = silver
    silver_full = f"{silver_schema}.{silver_table}"

    print(f"→ Bronze source : {bronze_full}")
    print(f"→ Silver target : {silver_full}")

    # -------------------------------------------------------
    # 3. Load column metadata
    # -------------------------------------------------------
    cur.execute("""
        SELECT column_name, silver_type
        FROM meta.table_column
        WHERE table_id = %s
        ORDER BY ordinal_pos;
    """, (bronze_table_id,))

    columns = cur.fetchall()
    if not columns:
        raise Exception("No column metadata found in meta.table_column.")

    cast_expr = []
    col_defs = []

    for col, silver_type in columns:
        col_q = f"\"{col}\""
        tgt_type = silver_type or "TEXT"

        if tgt_type.upper() in ("BIGINT", "INTEGER", "NUMERIC", "DECIMAL"):
            cast_expr.append(
                f"CAST(REPLACE(CAST({col_q} AS TEXT), ',', '') AS {tgt_type}) AS {col_q}"
            )
        else:
            cast_expr.append(f"CAST({col_q} AS {tgt_type}) AS {col_q}")

        col_defs.append(f"{col_q} {tgt_type}")

    cast_sql = ",\n".join(cast_expr)
    col_def_sql = ",\n".join(col_defs)

    # -------------------------------------------------------
    # 4. Fetch Silver key columns (NOT Bronze)
    # -------------------------------------------------------
    cur.execute("""
        SELECT column_name, key_order
        FROM meta.table_key
        WHERE table_id = %s
          AND is_active = TRUE
        ORDER BY key_order;
    """, (silver_table_id,))

    key_rows = cur.fetchall()
    if not key_rows:
        raise Exception("No key list found in meta.table_key.")

    key_cols = [f"\"{c}\"" for c, _ in key_rows]
    key_expr = ", ".join(key_cols)

    print(f"→ Key columns: {key_cols}")

    # -------------------------------------------------------
    # 5. Create Silver table (schema + table)
    # -------------------------------------------------------
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {silver_schema};")

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {silver_full} (
            {col_def_sql}
        );
    """)

    print("✓ Silver table ready.")

    # -------------------------------------------------------
    # 6. FULL REFRESH SILVER (CRITICAL FIX)
    # -------------------------------------------------------
    print("→ Truncating Silver table...")
    cur.execute(f"TRUNCATE TABLE {silver_full};")

    print("→ Loading data into Silver (deduplicated)...")
    insert_sql = f"""
        INSERT INTO {silver_full}
        SELECT DISTINCT ON ({key_expr})
            {cast_sql}
        FROM {bronze_full}
        ORDER BY {key_expr};
    """

    cur.execute(insert_sql)
    conn.commit()

    print(f"✓ SILVER LOAD COMPLETED → {silver_full}")
    print("====================================\n")

    cur.close()
    conn.close()


# -------------------------------------------------------
# CLI ENTRY POINT
# -------------------------------------------------------
if __name__ == "__main__":
    import sys

    if len(sys.argv) != 2:
        print("Usage: python load_silver.py <dataset_code>")
        sys.exit(1)

    load_silver(sys.argv[1])
