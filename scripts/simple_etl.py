"""
etl_test_full_refresh.py  -  olist_dw: raw -> staging -> dw (full refresh)

                 dim_customer   dim_product
                          \\     /
                     fact_order_items      (one row per item in an order)
                          /     \\
                  dim_seller   dim_date

extract >> transform >> [ 4 dims in parallel ] >> load_fact
"""
from contextlib import closing
from datetime import datetime, timedelta

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

CONN_ID = "olist_dw"
UNKNOWN_DATE_KEY = -1

RAW_COLS = {
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "products": [
        "product_id", "product_category_name", "product_weight_g", "product_photos_qty",
    ],
    "category_translation": ["product_category_name", "product_category_name_english"],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value",
    ],
}

DIMS = {
    "customer": {
        "id": "customer_id",
        "cols": {
            "customer_id": "TEXT", "customer_unique_id": "TEXT",
            "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "product": {
        "id": "product_id",
        "cols": {
            "product_id": "TEXT", "category_pt": "TEXT", "category_en": "TEXT",
            "weight_g": "INT", "photos_qty": "INT",
        },
    },
    "seller": {
        "id": "seller_id",
        "cols": {
            "seller_id": "TEXT", "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "date": {
        "id": "date_key",
        "cols": {
            "date_key": "INT", "full_date": "DATE", "year": "INT", "quarter": "INT",
            "month": "INT", "month_name": "TEXT", "day_name": "TEXT", "is_weekend": "BOOLEAN",
        },
    },
}

FACT_ID = ["order_id", "order_item_id"]
FACT_COLS = [
    "order_id", "order_item_id", "customer_key", "product_key", "seller_key",
    "purchase_date_key", "delivered_date_key", "estimated_date_key",
    "order_status", "price", "freight_value",
]


# ---------- helpers ----------
def read_df(sql, params=None):
    """Execute SQL query and return results as a DataFrame."""
    with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def insert_rows(cur, insert_sql, rows, batch=1000):
    """Insert SQL rows in batches."""
    if not rows:
        return
    for start in range(0, len(rows), batch):
        part = rows[start:start + batch]
        one_row = "(" + ", ".join(["%s"] * len(part[0])) + ")"
        sql = insert_sql.replace("VALUES %s", "VALUES " + ", ".join([one_row] * len(part)))
        cur.execute(sql, [val for row in part for val in row])


def write_df(df: pd.DataFrame, insert_sql, before_sql=None):
    """Write DataFrame into PostgreSQL inside one transaction."""
    df = df.astype(object).where(df.notna(), None)
    rows = list(df.itertuples(index=False, name=None))
    with closing(PostgresHook(CONN_ID).get_conn()) as conn:
        with conn, conn.cursor() as cur:
            if before_sql:
                cur.execute(before_sql)
            insert_rows(cur, insert_sql, rows)
    return len(rows)


def write_staging(df, name, col_types):
    """Recreate and load staging.{name}."""
    table = f"staging.{name}"
    ddl = ", ".join(f"{col} {typ}" for col, typ in col_types.items())
    return write_df(
        df[list(col_types)],
        f"INSERT INTO {table} ({', '.join(col_types)}) VALUES %s",
        before_sql=f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({ddl});",
    )


def to_date_key(dates):
    """2018-01-31 -> 20180131, missing date -> NULL."""
    return pd.to_numeric(dates.dt.strftime("%Y%m%d")).astype("Int64")


# ---------- DAG ----------
@dag(
    dag_id="simple_etl_full_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["olist", "etl", "full-refresh"],
)
def simple_etl_full_refresh():

    @task
    def extract():
        """Read row counts from raw.{name}."""
        counts = {}
        for name in RAW_COLS:
            counts[name] = int(read_df(f"SELECT count(*) AS n FROM raw.{name}")["n"].iloc[0])
        return counts

    @task
    def transform():
        """Read raw.{name}, clean, and write transformed tables into staging.{name}."""
        raw = {}
        for name, cols in RAW_COLS.items():
            df = read_df(f"SELECT {', '.join(c + '::text' for c in cols)} FROM raw.{name}")
            for col in df.columns:
                df[col] = df[col].str.strip()
            raw[name] = df.mask(df == "")

        dims, counts = {}, {}

        for name in ["customer", "seller"]:
            df = raw[f"{name}s"].rename(columns={
                f"{name}_zip_code_prefix": "zip_code_prefix",
                f"{name}_city": "city",
                f"{name}_state": "state",
            })
            df["state"] = df["state"].str.upper()
            dims[name] = df

        names = raw["category_translation"].dropna().drop_duplicates("product_category_name")
        df = raw["products"].merge(names, on="product_category_name", how="left")
        df = df.rename(columns={
            "product_category_name": "category_pt",
            "product_category_name_english": "category_en",
            "product_weight_g": "weight_g",
            "product_photos_qty": "photos_qty",
        })
        df["category_pt"] = df["category_pt"].fillna("unknown")
        df["category_en"] = df["category_en"].fillna(df["category_pt"])
        for col in ["weight_g", "photos_qty"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        dims["product"] = df

        orders = raw["orders"]
        orders["order_status"] = orders["order_status"].str.lower()
        for new, old in [
            ("purchase_date", "order_purchase_timestamp"),
            ("delivered_date", "order_delivered_customer_date"),
            ("estimated_date", "order_estimated_delivery_date"),
        ]:
            orders[new] = pd.to_datetime(orders[old], errors="coerce").dt.normalize()
            orders[f"{new}_key"] = to_date_key(orders[new])
        orders = orders.dropna(subset=["order_id", "customer_id", "purchase_date"])
        orders = orders.drop_duplicates(subset="order_id", keep="last")

        items = raw["order_items"]
        for col in ["order_item_id", "price", "freight_value"]:
            items[col] = pd.to_numeric(items[col], errors="coerce")
        items = items.dropna(subset=["order_id", "order_item_id", "product_id", "seller_id"])
        items = items.drop_duplicates(subset=FACT_ID, keep="last")

        fact = items.merge(orders, on="order_id", how="inner", validate="many_to_one")
        print(f"items without a valid order (dropped): {len(items) - len(fact)}")
        if fact.empty:
            raise ValueError("no order items left after transform")
        counts["order_items"] = write_staging(fact, "order_items", {
            "order_id": "TEXT", "order_item_id": "INT",
            "customer_id": "TEXT", "product_id": "TEXT", "seller_id": "TEXT",
            "purchase_date_key": "INT", "delivered_date_key": "INT", "estimated_date_key": "INT",
            "order_status": "TEXT", "price": "NUMERIC(12,2)", "freight_value": "NUMERIC(12,2)",
        })

        used = fact[["purchase_date", "delivered_date", "estimated_date"]]
        day = pd.Series(pd.date_range(used.min().min(), used.max().max()))
        dims["date"] = pd.DataFrame({
            "date_key": to_date_key(day),
            "full_date": day.dt.date,
            "year": day.dt.year,
            "quarter": day.dt.quarter,
            "month": day.dt.month,
            "month_name": day.dt.month_name(),
            "day_name": day.dt.day_name(),
            "is_weekend": day.dt.dayofweek >= 5,
        })

        for name, df in dims.items():
            id_col = DIMS[name]["id"]
            df = df.dropna(subset=[id_col]).drop_duplicates(subset=id_col, keep="last")
            counts[name] = write_staging(df, name, DIMS[name]["cols"])

        return counts

    @task
    def load_dim(name):
        """Full-refresh load staging.{name} into dw.dim_{name}."""
        cols = list(DIMS[name]["cols"])
        table = f"dw.dim_{name}"
        df = read_df(f"SELECT * FROM staging.{name}")
        truncate_sql = (
            f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE"
            if name != "date"
            else f"TRUNCATE TABLE {table} CASCADE"
        )
        return write_df(
            df[cols],
            f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s",
            before_sql=truncate_sql,
        )

    @task
    def load_fact() :
        """Full-refresh load staging.order_items into dw.fact_order_items."""
        df = read_df("SELECT * FROM staging.order_items")
        for col in ["purchase_date_key", "delivered_date_key", "estimated_date_key"]:
            df[col] = df[col].astype("Int64").fillna(UNKNOWN_DATE_KEY)

        for name in ["customer", "product", "seller"]:
            id_col, key_col = f"{name}_id", f"{name}_key"
            lookup = read_df(f"SELECT {key_col}, {id_col} FROM dw.dim_{name}")
            df = df.merge(lookup, on=id_col, how="left", validate="many_to_one")

        unknown_date_sql = """
            INSERT INTO dw.dim_date (
                date_key, full_date, year, quarter, month, month_name, day_name, is_weekend
            )
            VALUES (
                %s, DATE '1900-01-01', 0, 0, 0, 'Unknown', 'Unknown', FALSE
            )
            ON CONFLICT (date_key) DO NOTHING;
        """
        rows = list(
            df[FACT_COLS]
            .astype(object)
            .where(df[FACT_COLS].notna(), None)
            .itertuples(index=False, name=None)
        )

        with closing(PostgresHook(CONN_ID).get_conn()) as conn:
            with conn, conn.cursor() as cur:
                cur.execute(unknown_date_sql, (UNKNOWN_DATE_KEY,))
                cur.execute("TRUNCATE TABLE dw.fact_order_items RESTART IDENTITY")
                insert_rows(
                    cur,
                    f"INSERT INTO dw.fact_order_items ({', '.join(FACT_COLS)}) VALUES %s",
                    rows,
                )
        return len(rows)

    dim_tasks = [load_dim.override(task_id=f"load_dim_{name}")(name) for name in DIMS]
    extract() >> transform() >> dim_tasks >> load_fact()


simple_etl_full_refresh()