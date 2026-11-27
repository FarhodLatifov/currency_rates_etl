CREATE TABLE IF NOT EXISTS exchange_rates(
    rate_date DATE NOT NULL,
    base_currency VARCHAR(10) NOT NULL,
    target_currency VARCHAR(10) NOT NULL,
    rate NUMERIC(12,4) NOT NULL CHECK (rate > 0),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (rate_date, base_currency, target_currency)
)