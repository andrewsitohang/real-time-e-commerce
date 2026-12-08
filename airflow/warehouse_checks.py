import argparse
import json
import os
import re
import sys
from urllib.request import urlopen

import psycopg


def check_connector():
    with psycopg.connect(connect_timeout=10) as connection:
        row = connection.execute(
            "SELECT connector_name, topic_prefix FROM landing.cdc_source"
        ).fetchone()
    if row is None:
        raise SystemExit("No active CDC source in warehouse. Run the streaming verification first.")
    connector, prefix = row
    if not re.fullmatch(r"[a-z0-9_-]+", connector) or not re.fullmatch(r"[a-z0-9_]+", prefix):
        raise SystemExit("Invalid connector name or topic prefix in landing.cdc_source.")

    with urlopen(f"http://connect:8083/connectors/{connector}/status", timeout=10) as response:
        status = json.load(response)
    connector_state = status["connector"]["state"]
    task_states = [task["state"] for task in status["tasks"]]
    print(f"Debezium {connector} is {connector_state}, tasks {task_states}", file=sys.stderr)
    if connector_state != "RUNNING" or not task_states or any(state != "RUNNING" for state in task_states):
        raise SystemExit("Active Debezium connector and its tasks must be running.")
    print(prefix)


def validate_warehouse():
    with psycopg.connect(
        user="olist_dbt", password=os.environ["DBT_ENV_SECRET_PASSWORD"], connect_timeout=10
    ) as connection:
        summary = connection.execute("""
            WITH expected AS (
                SELECT business_date,
                       count(*) FILTER (WHERE included_in_sales) AS order_count,
                       coalesce(sum(merchandise_brl) FILTER (WHERE included_in_sales), 0) AS merchandise_brl,
                       coalesce(sum(freight_brl) FILTER (WHERE included_in_sales), 0) AS freight_brl,
                       coalesce(sum(collected_brl), 0) AS collected_brl
                FROM intermediate.int_order_financials
                GROUP BY business_date
            )
            SELECT count(m.business_date), coalesce(sum(m.order_count), 0),
                   count(*) FILTER (WHERE e.business_date IS NULL OR m.business_date IS NULL
                       OR (e.order_count, e.merchandise_brl, e.freight_brl, e.collected_brl)
                       IS DISTINCT FROM
                       (m.order_count, m.merchandise_brl, m.freight_brl, coalesce(m.collected_brl, 0)))
            FROM expected e FULL JOIN marts.mart_daily_sales m USING (business_date)
        """).fetchone()
    days, orders, mismatched_days = summary
    if not days or not orders or mismatched_days:
        raise SystemExit(f"Warehouse validation failed: {days} sales days, {orders} orders, {mismatched_days} mismatched days.")
    print(f"Warehouse validated: {days} sales days and {orders} orders. Daily merchandise, freight and collections reconcile.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("check", choices=("connector", "warehouse"))
    args = parser.parse_args()
    if args.check == "connector":
        check_connector()
    else:
        validate_warehouse()
