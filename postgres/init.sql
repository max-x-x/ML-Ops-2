CREATE TABLE IF NOT EXISTS scores (
    id SERIAL PRIMARY KEY,
    transaction_id TEXT NOT NULL,
    score FLOAT NOT NULL,
    fraud_flag INT NOT NULL,
    us_state TEXT,
    merch TEXT,
    cat_id TEXT,
    amount FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_scores_created_at ON scores (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_scores_us_state ON scores (us_state);
CREATE INDEX IF NOT EXISTS idx_scores_merch ON scores (merch);
