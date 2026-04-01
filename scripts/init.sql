-- Initialize the schema for the retail metrics analytics

CREATE TABLE IF NOT EXISTS window_metrics (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    product_id INTEGER,
    views BIGINT,
    carts BIGINT,
    purchases BIGINT,
    PRIMARY KEY (window_start, window_end, product_id)
);
