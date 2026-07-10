"""
DAG: generate_metadata
Auto-generates an LLM-ready metadata catalog for all ClickHouse tables.
Uses LLM to create human-readable descriptions, business context, and
semantic metadata that any AI system can use as context for data queries.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import os
import logging

log = logging.getLogger(__name__)

CLICKHOUSE_HOST = 'clickhouse'
METADATA_DIR = '/opt/airflow/metadata'

default_args = {
    'owner': 'stepan',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


def get_client():
    from clickhouse_driver import Client
    return Client(host=CLICKHOUSE_HOST)


def extract_schema(**context):
    """Pull schema information and sample data from all tables."""
    client = get_client()

    tables = ['stores', 'products', 'daily_sales']
    schema_info = {}

    for table in tables:
        columns = client.execute(f"DESCRIBE TABLE {table}")
        col_info = [{'name': c[0], 'type': c[1], 'default': c[2]} for c in columns]

        count = client.execute(f"SELECT count() FROM {table}")[0][0]

        samples = client.execute(f"SELECT * FROM {table} LIMIT 5")
        sample_data = []
        for row in samples:
            sample_data.append({col_info[i]['name']: str(row[i]) for i in range(len(row))})

        numeric_stats = {}
        for col in col_info:
            if any(t in col['type'] for t in ['UInt', 'Int', 'Float']):
                try:
                    stats = client.execute(
                        f"SELECT min({col['name']}), max({col['name']}), "
                        f"avg({col['name']}), uniqExact({col['name']}) "
                        f"FROM {table}"
                    )[0]
                    numeric_stats[col['name']] = {
                        'min': str(stats[0]),
                        'max': str(stats[1]),
                        'avg': str(round(float(stats[2]), 2)),
                        'unique_values': stats[3]
                    }
                except Exception:
                    pass

        schema_info[table] = {
            'columns': col_info,
            'row_count': count,
            'sample_data': sample_data,
            'numeric_stats': numeric_stats,
        }

    context['ti'].xcom_push(key='schema_info', value=schema_info)
    log.info(f"Extracted schema for {len(schema_info)} tables")


def generate_catalog(**context):
    """Send schema info to LLM to generate semantic metadata catalog."""
    from groq import Groq

    schema_info = context['ti'].xcom_pull(key='schema_info', task_ids='extract_schema')

    client = Groq(api_key=os.environ.get('ANTHROPIC_API_KEY'))

    prompt = f"""You are a data catalog architect. Given the following ClickHouse table schemas,
sample data, and statistics, generate a comprehensive metadata catalog that would allow
any LLM to understand and query this data warehouse without human explanation.

SCHEMA INFORMATION:
{json.dumps(schema_info, indent=2)}

For each table, generate a JSON object with:
- "table_name": name
- "business_description": 2-3 sentence description of what this table represents in a demand planning context
- "update_frequency": how often this data likely changes (daily, weekly, static)
- "primary_key": the column(s) that uniquely identify a row
- "columns": array of objects, each with:
  - "name": column name
  - "data_type": the ClickHouse type
  - "business_description": what this column means in plain English for demand planning
  - "example_values": 2-3 example values
  - "nullable": whether nulls are expected
  - "join_keys": other tables this column can join to (if applicable)
  - "use_cases": 1-2 example analytical questions this column helps answer
- "common_queries": 2-3 example analytical queries a business user might ask about this table
- "relationships": how this table connects to other tables in the warehouse

Return ONLY a valid JSON array of table objects. No markdown, no backticks, no preamble."""

    response = client.chat.completions.create(
        model="llama-3.3-70b-versatile",
        messages=[{"role": "user", "content": prompt}],
        max_tokens=4000,
        temperature=0.1,
    )

    raw_text = response.choices[0].message.content.strip()
    raw_text = raw_text.replace('```json', '').replace('```', '').strip()

    try:
        catalog = json.loads(raw_text)
    except json.JSONDecodeError:
        log.error(f"Failed to parse catalog: {raw_text[:500]}")
        catalog = [{"error": "Failed to generate catalog", "raw": raw_text[:1000]}]

    output = {
        "generated_at": datetime.utcnow().isoformat(),
        "generator": "Llama 3.3 70B via Groq API + Airflow DAG",
        "purpose": "LLM-ready metadata catalog for demand planning warehouse",
        "usage": "Include this catalog as context when prompting any LLM to query or analyze this data",
        "tables": catalog
    }

    os.makedirs(METADATA_DIR, exist_ok=True)
    catalog_path = os.path.join(METADATA_DIR, 'catalog.json')

    with open(catalog_path, 'w') as f:
        json.dump(output, f, indent=2)

    log.info(f"Generated metadata catalog with {len(catalog)} table definitions")
    log.info(f"Saved to {catalog_path}")

    context['ti'].xcom_push(key='catalog_path', value=catalog_path)


def validate_catalog(**context):
    """Validate the generated catalog has all required fields."""
    catalog_path = context['ti'].xcom_pull(key='catalog_path', task_ids='generate_catalog')

    with open(catalog_path, 'r') as f:
        catalog = json.load(f)

    tables = catalog.get('tables', [])
    required_fields = ['table_name', 'business_description', 'columns']
    required_col_fields = ['name', 'data_type', 'business_description']

    issues = []
    for table in tables:
        for field in required_fields:
            if field not in table:
                issues.append(f"Table missing '{field}': {table.get('table_name', 'unknown')}")

        for col in table.get('columns', []):
            for field in required_col_fields:
                if field not in col:
                    issues.append(
                        f"Column missing '{field}' in {table.get('table_name')}.{col.get('name', 'unknown')}"
                    )

    if issues:
        log.warning(f"Catalog validation found {len(issues)} issues:")
        for issue in issues:
            log.warning(f"  - {issue}")
    else:
        log.info("Catalog validation passed -- all required fields present")

    log.info(f"Catalog contains {len(tables)} tables")
    total_cols = sum(len(t.get('columns', [])) for t in tables)
    log.info(f"Total columns documented: {total_cols}")


with DAG(
    dag_id='generate_metadata',
    default_args=default_args,
    description='Auto-generate LLM-ready metadata catalog',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['metadata', 'ai', 'demand-planning'],
) as dag:

    t_extract = PythonOperator(
        task_id='extract_schema',
        python_callable=extract_schema,
    )

    t_generate = PythonOperator(
        task_id='generate_catalog',
        python_callable=generate_catalog,
    )

    t_validate = PythonOperator(
        task_id='validate_catalog',
        python_callable=validate_catalog,
    )

    t_extract >> t_generate >> t_validate