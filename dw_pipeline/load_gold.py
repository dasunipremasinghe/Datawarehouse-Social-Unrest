# load_gold.py
import os
from collections import defaultdict, deque
from dotenv import load_dotenv

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor

load_dotenv()

ONLY_DATASET_ID = os.getenv("ONLY_DATASET_ID")
ONLY_SCHEMA = os.getenv("ONLY_SCHEMA")

# --------------------------------------------------
# CONNECTION
# --------------------------------------------------

def get_connection_string() -> str:
    conn_str = os.getenv("POSTGRES_CONNECTION_STRING") or os.getenv("DATABASE_URL")
    if not conn_str:
        raise RuntimeError("Missing POSTGRES_CONNECTION_STRING or DATABASE_URL")

    if conn_str.startswith("postgresql+psycopg2://"):
        conn_str = conn_str.replace("postgresql+psycopg2://", "postgresql://", 1)

    if "sslmode=" not in conn_str:
        sep = "&" if "?" in conn_str else "?"
        conn_str += f"{sep}sslmode=require"

    return conn_str

def connect():
    return psycopg2.connect(get_connection_string())

# --------------------------------------------------
# SQL SPLITTER
# --------------------------------------------------

def split_sql_statements(sql_text: str):
    s = (sql_text or "").strip()
    if not s:
        return []

    out, buf = [], []
    in_single = False
    in_dollar = False
    dollar_tag = None
    i = 0

    while i < len(s):
        ch = s[i]

        if not in_dollar and ch == "'":
            buf.append(ch)
            if in_single and i + 1 < len(s) and s[i + 1] == "'":
                buf.append(s[i + 1])
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue

        if not in_single and ch == "$":
            j = i + 1
            while j < len(s) and s[j] != "$" and (s[j].isalnum() or s[j] == "_"):
                j += 1
            if j < len(s) and s[j] == "$":
                tag = s[i : j + 1]
                if not in_dollar:
                    in_dollar = True
                    dollar_tag = tag
                elif tag == dollar_tag:
                    in_dollar = False
                    dollar_tag = None
                buf.append(tag)
                i = j + 1
                continue

        if ch == ";" and not in_single and not in_dollar:
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    last = "".join(buf).strip()
    if last:
        out.append(last)

    return out

# --------------------------------------------------
# METADATA FETCH
# --------------------------------------------------

def fetch_gold_tables(conn):
    where = ["t.layer = 'gold'", "t.is_active = true"]
    params = []

    if ONLY_DATASET_ID:
        where.append("t.dataset_id = %s")
        params.append(int(ONLY_DATASET_ID))

    if ONLY_SCHEMA:
        where.append("t.schema_name = %s")
        params.append(ONLY_SCHEMA)

    q = f"""
        SELECT t.table_id, t.schema_name, t.table_name
        FROM meta.tables t
        WHERE {" AND ".join(where)}
        ORDER BY t.table_id;
    """

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(q, params)
        return cur.fetchall()

def fetch_dependencies(conn, table_ids):
    if not table_ids:
        return []

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT parent_table_id, child_table_id
            FROM meta.table_dependency
            WHERE parent_table_id = ANY(%s)
              AND child_table_id  = ANY(%s);
            """,
            (table_ids, table_ids),
        )
        return cur.fetchall()

def topo_sort(table_ids, deps):
    graph = defaultdict(list)
    indeg = {tid: 0 for tid in table_ids}

    for d in deps:
        p = int(d["parent_table_id"])
        c = int(d["child_table_id"])
        graph[p].append(c)
        indeg[c] += 1

    q = deque([k for k, v in indeg.items() if v == 0])
    order = []

    while q:
        n = q.popleft()
        order.append(n)
        for nxt in graph[n]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                q.append(nxt)

    if len(order) != len(table_ids):
        raise RuntimeError("Dependency cycle detected")

    return order

def fetch_rules(conn, table_id):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT rule_id, rule_order, rule_name, load_type, sql_text
            FROM meta.transform_rule
            WHERE target_table_id = %s
              AND is_active = true
            ORDER BY rule_order, rule_id;
            """,
            (table_id,),
        )
        return cur.fetchall()

# --------------------------------------------------
# EXEC HELPERS
# --------------------------------------------------

def run_rule_statements(cur, rule_name: str, sql_text: str):
    for stmt in split_sql_statements(sql_text):
        try:
            cur.execute(stmt)
        except Exception as e:
            print(f"\n❌ Failed executing statement in rule: {rule_name}")
            print("---- Statement (start) ----")
            print(stmt)
            print("---- Statement (end) ----\n")
            raise

def table_exists(cur, schema: str, table: str) -> bool:
    full_name = f"{schema}.{table}"
    cur.execute("SELECT to_regclass(%s)", (full_name,))
    return cur.fetchone()[0] is not None

# --------------------------------------------------
# SAFE TRUNCATION (FIXED)
# --------------------------------------------------

def truncate_with_dependents(cur, schema: str, table: str) -> None:
    full_name = f"{schema}.{table}"

    # ✅ Do NOT crash if table is missing
    cur.execute("SELECT to_regclass(%s)", (full_name,))
    if cur.fetchone()[0] is None:
        print(f"   [SKIP] truncate: {full_name} does not exist yet")
        return

    # ✅ Safe FK lookup (no ::regclass on missing table)
    cur.execute(
        """
        SELECT conrelid::regclass::text AS child_table
        FROM pg_constraint
        WHERE confrelid = to_regclass(%s)
          AND contype = 'f';
        """,
        (full_name,),
    )

    children = [r[0] for r in cur.fetchall()]  # ["gold.fact_x", "gold.other_dim", ...]

    # Optional: truncate children first (clear logs + explicit order)
    if children:
        print(f"   🔥 Truncating dependent tables: {', '.join(children)}")
        child_idents = []
        for child in children:
            child_schema, child_table = child.split(".", 1)
            child_idents.append(
                sql.SQL("{}.{}").format(sql.Identifier(child_schema), sql.Identifier(child_table))
            )
        cur.execute(sql.SQL("TRUNCATE TABLE {} CASCADE;").format(sql.SQL(", ").join(child_idents)))

    print(f"   🔄 Truncating {full_name}")
    cur.execute(
        sql.SQL("TRUNCATE TABLE {}.{} CASCADE;").format(sql.Identifier(schema), sql.Identifier(table))
    )

# --------------------------------------------------
# EXECUTION (FIXED ORDER: DDL -> TRUNCATE -> DML)
# --------------------------------------------------

def execute_table(conn, table_id, schema_name, table_name):
    rules = fetch_rules(conn, table_id)
    if not rules:
        print(f"⚠️  SKIP {schema_name}.{table_name} — no rules")
        return

    load_type = (rules[0]["load_type"] or "").lower()

    print(f"\n=== BUILD {schema_name}.{table_name} (table_id={table_id}) | load_type={load_type} ===")

    ddl_rules = [r for r in rules if (r["rule_name"] or "").lower().startswith("ddl_")]
    other_rules = [r for r in rules if r not in ddl_rules]

    with conn.cursor() as cur:
        # 1) ✅ DDL FIRST (creates tables before any truncate)
        for r in ddl_rules:
            print(f"--- Rule {r['rule_order']} | {r['rule_name']} ---")
            run_rule_statements(cur, r["rule_name"], r["sql_text"])

        # 2) ✅ Truncate only after DDL (and safe if still missing)
        if load_type == "full":
            truncate_with_dependents(cur, schema_name, table_name)

        # 3) ✅ DML / Others
        for r in other_rules:
            print(f"--- Rule {r['rule_order']} | {r['rule_name']} ---")
            run_rule_statements(cur, r["rule_name"], r["sql_text"])

# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():
    conn = connect()
    try:
        tables = fetch_gold_tables(conn)
        ids = [int(t["table_id"]) for t in tables]
        deps = fetch_dependencies(conn, ids)
        order = topo_sort(ids, deps)

        table_map = {int(t["table_id"]): t for t in tables}

        print("Connection OK")
        print(f"Gold tables found: {len(ids)}")
        print(f"Build order: {order}")

        for tid in order:
            t = table_map[tid]
            execute_table(conn, tid, t["schema_name"], t["table_name"])

        conn.commit()
        print("\n✅ GOLD build completed successfully")

    except Exception:
        conn.rollback()
        print("\n❌ GOLD build failed (rolled back)")
        raise
    finally:
        conn.close()

if __name__ == "__main__":
    main()
