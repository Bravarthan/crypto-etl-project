# ============================================================
# CoinGecko Crypto ETL Pipeline (Astro Runtime 3 Compatible)
# ============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import requests
import pandas as pd
import json
import os
from datetime import datetime, timedelta


# ============================================================
# Default DAG Arguments
# ============================================================

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# ============================================================
# TASK 1: Extract Data
# ============================================================

def extract_crypto_data(**context):
    url = "https://api.coingecko.com/api/v3/coins/markets"

    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 10,
        "page": 1,
        "sparkline": False,
    }

    response = requests.get(url, params=params)

    if response.status_code != 200:
        raise Exception("Failed to fetch data from CoinGecko API")

    data = response.json()

    print(f"✅ Extracted {len(data)} records")

    context["ti"].xcom_push(key="raw_data", value=data)


# ============================================================
# TASK 2: Transform Data
# ============================================================

def transform_crypto_data(**context):
    ti = context["ti"]
    raw_data = ti.xcom_pull(
        key="raw_data", task_ids="extract_crypto_data"
    )

    transformed_data = []

    for coin in raw_data:
        transformed_data.append({
            "coin_id": coin["id"],
            "symbol": coin["symbol"],
            "name": coin["name"],
            "current_price": coin["current_price"],
            "market_cap": coin["market_cap"],
            "total_volume": coin["total_volume"],
            "last_updated": coin["last_updated"],
            "etl_processed_at": datetime.utcnow().isoformat(),  # FIXED
        })

    print(f"✅ Transformed {len(transformed_data)} records")

    ti.xcom_push(key="transformed_data", value=transformed_data)


# ============================================================
# TASK 3: Validate Data
# ============================================================

def validate_crypto_data(**context):
    ti = context["ti"]
    data = ti.xcom_pull(
        key="transformed_data", task_ids="transform_crypto_data"
    )

    df = pd.DataFrame(data)
    errors = []

    if df["coin_id"].isnull().any():
        errors.append("Null values found in coin_id")

    if (df["current_price"] <= 0).any():
        errors.append("Prices must be greater than 0")

    if len(df) < 5:
        errors.append("Less than 5 records found")

    if not pd.api.types.is_numeric_dtype(df["current_price"]):
        errors.append("current_price is not numeric")

    if errors:
        raise ValueError("Data validation failed:\n" + "\n".join(errors))

    print(f"✅ Validation passed for {len(df)} records")

    ti.xcom_push(key="validated_data", value=data)


# ============================================================
# TASK 4: Create Table
# ============================================================

def create_table():
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS crypto_prices (
        coin_id TEXT,
        symbol TEXT,
        name TEXT,
        current_price NUMERIC,
        market_cap NUMERIC,
        total_volume NUMERIC,
        last_updated TIMESTAMP,
        etl_processed_at TIMESTAMP
    );
    """

    pg_hook.run(create_table_sql)
    print("✅ Table ensured.")


# ============================================================
# TASK 5: Load Data
# ============================================================

def load_crypto_data(**context):
    ti = context["ti"]
    data = ti.xcom_pull(
        key="validated_data", task_ids="validate_crypto_data"
    )

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    insert_sql = """
    INSERT INTO crypto_prices (
        coin_id, symbol, name, current_price,
        market_cap, total_volume,
        last_updated, etl_processed_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
    """

    for row in data:
        cursor.execute(insert_sql, (
            row["coin_id"],
            row["symbol"],
            row["name"],
            row["current_price"],
            row["market_cap"],
            row["total_volume"],
            row["last_updated"],
            datetime.fromisoformat(row["etl_processed_at"]),  # FIXED
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"✅ Loaded {len(data)} records into PostgreSQL")


# ============================================================
# TASK 6: Generate Report
# ============================================================

def generate_quality_report(**context):
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    query = """
    SELECT 
        COUNT(*),
        MIN(current_price),
        MAX(current_price),
        AVG(current_price),
        COUNT(DISTINCT coin_id)
    FROM crypto_prices
    WHERE etl_processed_at::date = CURRENT_DATE;
    """

    cursor.execute(query)
    result = cursor.fetchone()

    report = {
        "execution_date": context["ds"],
        "total_records": result[0],
        "min_price": float(result[1]) if result[1] else 0,
        "max_price": float(result[2]) if result[2] else 0,
        "avg_price": float(result[3]) if result[3] else 0,
        "unique_coins": result[4],
    }

    report_dir = f"{context['dag'].folder}/include/reports/"
    os.makedirs(report_dir, exist_ok=True)

    file_path = f"{report_dir}quality_report_{context['ds']}.json"

    with open(file_path, "w") as f:
        json.dump(report, f, indent=4)

    print("📊 Quality Report Generated")
    print(json.dumps(report, indent=4))

    cursor.close()
    conn.close()


# ============================================================
# TASK 7: Archive + Retention
# ============================================================

def archive_crypto_data(**context):
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")

    query = """
    SELECT * FROM crypto_prices
    WHERE etl_processed_at::date = CURRENT_DATE;
    """

    df = pg_hook.get_pandas_df(query)

    archive_dir = f"{context['dag'].folder}/include/archives/"
    os.makedirs(archive_dir, exist_ok=True)

    file_path = f"{archive_dir}crypto_prices_{context['ds']}.csv"
    df.to_csv(file_path, index=False)

    print(f"💾 Archived {len(df)} records")

    # Delete files older than 7 days
    import time
    now = time.time()

    for file in os.listdir(archive_dir):
        full_path = os.path.join(archive_dir, file)
        if os.path.isfile(full_path):
            if os.stat(full_path).st_mtime < now - 7 * 86400:
                os.remove(full_path)
                print(f"🗑️ Deleted old archive: {file}")


# ============================================================
# DAG Definition
# ============================================================

with DAG(
    dag_id="coingecko_etl_pipeline",
    default_args=default_args,
    description="Crypto ETL with Validation, Reporting & Archiving",
    schedule="@daily",  # FIXED
    start_date=datetime(2024, 1, 1),  # FIXED
    catchup=False,
    tags=["crypto", "etl"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_crypto_data",
        python_callable=extract_crypto_data,
    )

    transform_task = PythonOperator(
        task_id="transform_crypto_data",
        python_callable=transform_crypto_data,
    )

    validate_task = PythonOperator(
        task_id="validate_crypto_data",
        python_callable=validate_crypto_data,
    )

    create_table_task = PythonOperator(
        task_id="create_table",
        python_callable=create_table,
    )

    load_task = PythonOperator(
        task_id="load_crypto_data",
        python_callable=load_crypto_data,
    )

    report_task = PythonOperator(
        task_id="generate_quality_report",
        python_callable=generate_quality_report,
    )

    archive_task = PythonOperator(
        task_id="archive_crypto_data",
        python_callable=archive_crypto_data,
    )

    extract_task >> transform_task >> validate_task >> create_table_task >> load_task >> report_task >> archive_task
