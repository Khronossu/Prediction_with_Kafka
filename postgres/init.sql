-- Session-level features + ML prediction (Spark writes here)
CREATE TABLE IF NOT EXISTS session_features (
    session_id          TEXT,
    window_start        TIMESTAMPTZ,
    window_end          TIMESTAMPTZ,
    event_count         INT,
    avg_time_on_page_ms FLOAT,
    avg_scroll_depth    FLOAT,
    max_scroll_depth    FLOAT,
    unique_pages        INT,
    unique_categories   INT,
    stddev_time         FLOAT,
    prediction          TEXT,
    processed_at        TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (session_id, window_start)
);

-- Malformed events that failed JSON parsing
CREATE TABLE IF NOT EXISTS dead_letter (
    raw_value   TEXT,
    error       TEXT,
    received_at TIMESTAMPTZ DEFAULT NOW()
);

-- Index for time-range queries on session features
CREATE INDEX IF NOT EXISTS idx_session_features_window_start
    ON session_features (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_session_features_prediction
    ON session_features (prediction);
