CREATE OR REPLACE VIEW v_currency_dynamics AS 
WITH rates_with_prev AS (
    SELECT 
        rate_date, 
        base_currency, 
        target_currency, 
        rate,
        LAG(rate) OVER(PARTITION BY base_currency, target_currency ORDER BY rate_date) AS prev_rate
    FROM exchange_rates
)
SELECT 
    rate_date,
    base_currency,
    target_currency,
    rate,
    prev_rate,
    rate - prev_rate AS daily_change,
    ROUND((rate - prev_rate) / prev_rate * 100, 2) AS change_pct
FROM rates_with_prev