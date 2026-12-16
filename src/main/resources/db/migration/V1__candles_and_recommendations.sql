CREATE TABLE candle (
    event_id text PRIMARY KEY,
    run_id text NOT NULL,
    ticker text NOT NULL,
    sequence_number bigint NOT NULL CHECK (sequence_number >= 0),
    candle_time timestamptz NOT NULL,
    event jsonb NOT NULL
);

CREATE TABLE recommendation (
    source_event_id text PRIMARY KEY REFERENCES candle (event_id),
    recommendation_id uuid NOT NULL UNIQUE,
    event_id uuid NOT NULL UNIQUE,
    delivery_order bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    message jsonb NOT NULL,
    published_at timestamptz
);

CREATE INDEX recommendation_pending ON recommendation (delivery_order) WHERE published_at IS NULL;
