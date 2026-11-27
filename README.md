## Что делает проект: ежедневный сбор курсов 160+ валют к USD и расчет дневной динамики.

## Архитектура и стек: Python, Apache Airflow (TaskFlow API), PostgreSQL, Docker Compose, SQL (CTE, Window Functions).

## Инженерные решения (ключевое для собеседования):

### Идемпотентная загрузка через ON CONFLICT DO UPDATE (защита от дублей при перезапусках).

### Составной PRIMARY KEY (rate_date, base_currency, target_currency) и CHECK (rate > 0).

### Автоматические ретраи (retries=2) при сбоях API.

### Аналитическая витрина v_currency_dynamics с оконной функцией LAG().

## Как запустить локально: 3 команды (docker compose up -d, применение init.sql и mart.sql, запуск DAG в UI).