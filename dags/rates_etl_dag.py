from datetime import datetime, timedelta, timezone

import psycopg2
import requests
from airflow.decorators import dag, task
from psycopg2.extras import execute_values

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="rates_etl_pipeline",
    start_date=datetime(2026, 11, 25),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
)
def pipeline():

    @task
    def extract() -> dict:
        url = "https://open.er-api.com/v6/latest/USD"
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as e:
            print(f"Network or JSON error: {e}")
            raise

    @task
    def transform(raw_data: dict) -> list[dict]:
        ts = raw_data["time_last_update_unix"]
        rate_date = datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
        base_currency = raw_data.get("base_code", "USD")
        rates = raw_data.get("rates", {})

        clean_data = []
        for target_currency, rate in rates.items():
            if rate is not None and float(rate) > 0:
                clean_data.append(
                    {
                        "rate_date": rate_date,
                        "base_currency": base_currency,
                        "target_currency": target_currency,
                        "rate": round(float(rate), 4),
                    }
                )
        return clean_data

    @task
    def load(records: list[dict]) -> None:
        if not records:
            return

        conn_params = {
            "host": "postgres",
            "port": 5432,
            "dbname": "rates_db",
            "user": "de_user",
            "password": "de_password",
        }

        values = [
            (r["rate_date"], r["base_currency"], r["target_currency"], r["rate"])
            for r in records
        ]

        query = """
            INSERT INTO exchange_rates (rate_date, base_currency, target_currency, rate)
            VALUES %s
            ON CONFLICT (rate_date, base_currency, target_currency)
            DO UPDATE SET
                rate = EXCLUDED.rate,
                loaded_at = CURRENT_TIMESTAMP;
        """

        with psycopg2.connect(**conn_params) as conn:
            with conn.cursor() as cur:
                execute_values(cur, query, values)

    raw = extract()
    clean = transform(raw)
    load(clean)


pipeline()