"""
DAG: ingest_demand_data
Ingests raw CSV demand data, cleans it, and loads into ClickHouse.
Handles: deduplication, null handling, type validation, and derived metrics.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import logging

log = logging.getLogger(__name__)

CLICKHOUSE_HOST = 'clickhouse'
DATA_DIR = '/opt/airflow/data'

default_args = {
    'owner': 'stepan',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}


def get_client():
    from clickhouse_driver import Client
    return Client(host=CLICKHOUSE_HOST)


def load_stores(**context):
    """Load store dimension data into ClickHouse."""
    df = pd.read_csv(f'{DATA_DIR}/stores.csv')
    client = get_client()

    client.execute('TRUNCATE TABLE IF EXISTS stores')

    records = df.to_dict('records')
    client.execute(
        'INSERT INTO stores (store_id, store_name, city, state, region) VALUES',
        [(r['store_id'], r['store_name'], r['city'], r['state'], r['region']) for r in records]
    )
    log.info(f"Loaded {len(records)} stores into ClickHouse")


def load_products(**context):
    """Load product dimension data into ClickHouse."""
    df = pd.read_csv(f'{DATA_DIR}/products.csv')
    client = get_client()

    client.execute('TRUNCATE TABLE IF EXISTS products')

    records = df.to_dict('records')
    client.execute(
        'INSERT INTO products (product_id, product_name, category, sub_category, unit_price) VALUES',
        [(r['product_id'], r['product_name'], r['category'], r['sub_category'], r['unit_price'])
         for r in records]
    )
    log.info(f"Loaded {len(records)} products into ClickHouse")


def clean_and_load_sales(**context):
    """
    Clean raw sales data and load into ClickHouse.
    Handles: nulls, duplicates, type casting, derived metrics.
    """
    df = pd.read_csv(f'{DATA_DIR}/daily_sales.csv')
    initial_rows = len(df)
    log.info(f"Raw data: {initial_rows} rows")

    # --- CLEANING ---

    # 1. Remove exact duplicates
    df = df.drop_duplicates()
    dupes_removed = initial_rows - len(df)
    log.info(f"Removed {dupes_removed} duplicate rows")

    # 2. Handle null revenue: fill with units_sold * avg unit price for that product
    null_revenue = df['revenue'].isna().sum()
    if null_revenue > 0:
        # Load product prices for imputation
        products = pd.read_csv(f'{DATA_DIR}/products.csv')
        price_map = products.set_index('product_id')['unit_price'].to_dict()
        mask = df['revenue'].isna()
        df.loc[mask, 'revenue'] = df.loc[mask].apply(
            lambda row: round(row['units_sold'] * price_map.get(row['product_id'], 0) * (1 - row['discount']), 2),
            axis=1
        )
        log.info(f"Imputed {null_revenue} null revenue values")

    # 3. Validate data types
    df['sale_date'] = pd.to_datetime(df['sale_date']).dt.date
    df['store_id'] = df['store_id'].astype(int)
    df['product_id'] = df['product_id'].astype(int)
    df['units_sold'] = df['units_sold'].astype(int)
    df['revenue'] = df['revenue'].astype(float)
    df['discount'] = df['discount'].astype(float)
    df['profit'] = df['profit'].astype(float)

    # 4. Flag suspicious values (log but don't remove -- let AI quality check investigate)
    suspicious_units = df[df['units_sold'] > 500]
    if len(suspicious_units) > 0:
        log.warning(f"Found {len(suspicious_units)} rows with units_sold > 500 -- flagged for review")

    negative_profit = df[df['profit'] < 0]
    if len(negative_profit) > 0:
        log.warning(f"Found {len(negative_profit)} rows with negative profit -- flagged for review")

    # --- LOAD ---
    client = get_client()
    client.execute('TRUNCATE TABLE IF EXISTS daily_sales')

    # Batch insert for performance
    batch_size = 10000
    records = df.to_dict('records')

    for i in range(0, len(records), batch_size):
        batch = records[i:i + batch_size]
        client.execute(
            '''INSERT INTO daily_sales
               (sale_date, store_id, product_id, units_sold, revenue, discount, profit, order_id)
               VALUES''',
            [(r['sale_date'], r['store_id'], r['product_id'], r['units_sold'],
              r['revenue'], r['discount'], r['profit'], r['order_id'])
             for r in batch]
        )

    log.info(f"Loaded {len(records)} cleaned rows into ClickHouse (batch size: {batch_size})")

    # Push stats to XCom for downstream tasks
    context['ti'].xcom_push(key='stats', value={
        'raw_rows': initial_rows,
        'dupes_removed': dupes_removed,
        'nulls_imputed': null_revenue,
        'final_rows': len(records),
        'suspicious_units': len(suspicious_units),
        'negative_profit': len(negative_profit),
    })


def verify_load(**context):
    """Verify data loaded correctly by checking row counts and basic stats."""
    client = get_client()

    tables = {
        'stores': client.execute('SELECT count() FROM stores')[0][0],
        'products': client.execute('SELECT count() FROM products')[0][0],
        'daily_sales': client.execute('SELECT count() FROM daily_sales')[0][0],
    }

    date_range = client.execute(
        'SELECT min(sale_date), max(sale_date) FROM daily_sales'
    )[0]

    log.info("=== LOAD VERIFICATION ===")
    for table, count in tables.items():
        log.info(f"  {table}: {count} rows")
    log.info(f"  Date range: {date_range[0]} to {date_range[1]}")

    # Fail if critical tables are empty
    for table, count in tables.items():
        if count == 0:
            raise ValueError(f"Table {table} is empty after load!")

    log.info("Verification passed")


with DAG(
    dag_id='ingest_demand_data',
    default_args=default_args,
    description='Ingest, clean, and load demand planning data into ClickHouse',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'demand-planning'],
) as dag:

    t_stores = PythonOperator(
        task_id='load_stores',
        python_callable=load_stores,
    )

    t_products = PythonOperator(
        task_id='load_products',
        python_callable=load_products,
    )

    t_sales = PythonOperator(
        task_id='clean_and_load_sales',
        python_callable=clean_and_load_sales,
    )

    t_verify = PythonOperator(
        task_id='verify_load',
        python_callable=verify_load,
    )

    [t_stores, t_products] >> t_sales >> t_verify