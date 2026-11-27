# Currency Rates ETL Pipeline

Автоматизированный ETL-пайплайн для ежедневного сбора курсов 160+ мировых валют к USD, их идемпотентной загрузки в PostgreSQL и расчета дневной динамики через аналитическую SQL-витрину.

## Стек технологий

- **Язык:** Python 3
- **Оркестрация:** Apache Airflow 2.10 (TaskFlow API)
- **Хранилище:** PostgreSQL 16
- **Инфраструктура:** Docker, Docker Compose
- **SQL:** DDL, `ON CONFLICT DO UPDATE` (UPSERT), CTE, оконные функции (`LAG`)

## Архитектура пайплайна

```text
Public API (open.er-api.com)
        │
        ▼
Apache Airflow DAG (rates_etl_pipeline, @daily)
  ├── 1. extract()   — HTTP-запрос с таймаутом и проверкой статуса
  ├── 2. transform() — очистка, приведение типов, фильтрация (rate > 0)
  └── 3. load()      — пакетная загрузка (execute_values) с UPSERT
        │
        ▼
PostgreSQL (таблица exchange_rates)
        │
        ▼
SQL-витрина (VIEW v_currency_dynamics) — расчет daily_change и change_pct
