"""
DAG: data_quality_ai
AI-powered data quality checks using Groq LLM.
Pulls summary statistics from ClickHouse, sends them to LLM for anomaly detection,
and stores findings in a quality report table.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import os
import logging

log = logging.getLogger(__name__)

CLICKHOUSE_HOST = 'clickhouse'

default_args = {
    'owner': 'stepan',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


def get_client():
    from clickhouse_driver import Client
    return Client(host=CLICKHOUSE_HOST)


def collect_statistics(**context):
    """Pull summary statistics from every table for AI analysis."""
    client = get_client()
    stats = {}

    sales_stats = {}
    sales_stats['total_rows'] = client.execute('SELECT count() FROM daily_sales')[0][0]
    sales_stats['date_range'] = [
        str(x) for x in client.execute('SELECT min(sale_date), max(sale_date) FROM daily_sales')[0]
    ]
    sales_stats['null_counts'] = {
        'revenue': client.execute("SELECT countIf(revenue = 0) FROM daily_sales")[0][0],
        'profit': client.execute("SELECT countIf(profit = 0) FROM daily_sales")[0][0],
    }
    sales_stats['negative_profit_count'] = client.execute(
        "SELECT count() FROM daily_sales WHERE profit < 0"
    )[0][0]
    sales_stats['negative_profit_by_store'] = [
        {'store_id': r[0], 'count': r[1]}
        for r in client.execute(
            "SELECT store_id, count() FROM daily_sales WHERE profit < 0 GROUP BY store_id ORDER BY count() DESC LIMIT 5"
        )
    ]
    sales_stats['units_sold_distribution'] = {
        'min': client.execute("SELECT min(units_sold) FROM daily_sales")[0][0],
        'max': client.execute("SELECT max(units_sold) FROM daily_sales")[0][0],
        'avg': round(client.execute("SELECT avg(units_sold) FROM daily_sales")[0][0], 2),
        'p99': round(client.execute("SELECT quantile(0.99)(units_sold) FROM daily_sales")[0][0], 2),
    }
    sales_stats['extreme_units'] = [
        {'date': str(r[0]), 'store_id': r[1], 'product_id': r[2], 'units': r[3]}
        for r in client.execute(
            "SELECT sale_date, store_id, product_id, units_sold FROM daily_sales WHERE units_sold > 500 ORDER BY units_sold DESC LIMIT 10"
        )
    ]
    sales_stats['sales_by_store'] = [
        {'store_id': r[0], 'total_days_with_sales': r[1], 'total_revenue': round(r[2], 2)}
        for r in client.execute(
            "SELECT store_id, uniqExact(sale_date), sum(revenue) FROM daily_sales GROUP BY store_id ORDER BY store_id"
        )
    ]
    sales_stats['monthly_revenue'] = [
        {'month': str(r[0]), 'revenue': round(r[1], 2), 'transactions': r[2]}
        for r in client.execute(
            "SELECT toStartOfMonth(sale_date) as m, sum(revenue), count() FROM daily_sales GROUP BY m ORDER BY m"
        )
    ]

    stats['daily_sales'] = sales_stats
    stats['stores'] = {'count': client.execute('SELECT count() FROM stores')[0][0]}
    stats['products'] = {'count': client.execute('SELECT count() FROM products')[0][0]}

    context['ti'].xcom_push(key='table_stats', value=stats)
    log.info(f"Collected statistics for {len(stats)} tables")
    return stats


def ai_quality_check(**context):
    """Send statistics to Groq LLM for anomaly detection."""
    from groq import Groq

    stats = context['ti'].xcom_pull(key='table_stats', task_ids='collect_statistics')

    client = Groq(api_key=os.environ.get('ANTHROPIC_API_KEY'))

    prompt = f"""You are a senior data quality analyst reviewing a demand planning data warehouse.
Below are summary statistics from our ClickHouse tables. Your job is to identify data quality issues,
anomalies, and anything suspicious that could affect downstream reporting or AI/ML models.

TABLE STATISTICS:
{json.dumps(stats, indent=2)}

For each issue found, return a JSON array of objects with these fields:
- "table_name": which table the issue is in
- "check_type": category (e.g., "missing_data", "outlier", "negative_values", "duplicates", "trend_anomaly")
- "severity": "critical", "warning", or "info"
- "description": clear explanation of what's wrong
- "recommended_fix": actionable fix

Return ONLY valid JSON. No markdown, no backticks, no preamble. Just the array."""

    response = client.chat.completions.create(
        model="llama-3.3-70b-versatile",
        messages=[{"role": "user", "content": prompt}],
        max_tokens=2000,
        temperature=0.1,
    )

    raw_text = response.choices[0].message.content.strip()
    raw_text = raw_text.replace('```json', '').replace('```', '').strip()

    try:
        findings = json.loads(raw_text)
    except json.JSONDecodeError:
        log.error(f"Failed to parse LLM response: {raw_text[:500]}")
        findings = [{
            "table_name": "unknown",
            "check_type": "parse_error",
            "severity": "warning",
            "description": "AI quality check response could not be parsed",
            "recommended_fix": "Review raw output manually"
        }]

    log.info(f"AI found {len(findings)} quality issues:")
    for f in findings:
        log.info(f"  [{f['severity'].upper()}] {f['table_name']}: {f['description']}")

    context['ti'].xcom_push(key='findings', value=findings)
    return findings


def store_findings(**context):
    """Store AI quality findings in ClickHouse for tracking over time."""
    findings = context['ti'].xcom_pull(key='findings', task_ids='ai_quality_check')
    client = get_client()

    for f in findings:
        client.execute(
            """INSERT INTO data_quality_reports
               (table_name, check_type, severity, description, recommended_fix, raw_stats)
               VALUES""",
            [(
                f.get('table_name', 'unknown'),
                f.get('check_type', 'unknown'),
                f.get('severity', 'info'),
                f.get('description', ''),
                f.get('recommended_fix', ''),
                json.dumps(f)
            )]
        )

    log.info(f"Stored {len(findings)} quality findings in data_quality_reports")

    critical = sum(1 for f in findings if f.get('severity') == 'critical')
    warnings = sum(1 for f in findings if f.get('severity') == 'warning')
    info = sum(1 for f in findings if f.get('severity') == 'info')
    log.info(f"Summary: {critical} critical, {warnings} warnings, {info} info")

    if critical > 0:
        log.warning(f"ALERT: {critical} critical data quality issues detected!")


with DAG(
    dag_id='data_quality_ai',
    default_args=default_args,
    description='AI-powered data quality checks using LLM',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['quality', 'ai', 'demand-planning'],
) as dag:

    t_stats = PythonOperator(
        task_id='collect_statistics',
        python_callable=collect_statistics,
    )

    t_ai = PythonOperator(
        task_id='ai_quality_check',
        python_callable=ai_quality_check,
    )

    t_store = PythonOperator(
        task_id='store_findings',
        python_callable=store_findings,
    )

    t_stats >> t_ai >> t_store