CREATE TABLE scores (
 id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 transaction_id TEXT UNIQUE NOT NULL,
 score DOUBLE PRECISION NOT NULL CHECK(score BETWEEN 0 AND 1),
 fraud_flag SMALLINT NOT NULL CHECK(fraud_flag IN(0,1)),
 model_version TEXT NOT NULL,
 us_state TEXT NOT NULL,
 merch TEXT NOT NULL,
 cat_id TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX scores_created ON scores(created_at DESC);
CREATE ROLE grafana_reader LOGIN PASSWORD 'reader_local';
GRANT CONNECT ON DATABASE fraud TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON scores TO grafana_reader;
