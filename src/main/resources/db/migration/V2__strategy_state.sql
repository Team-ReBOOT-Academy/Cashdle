CREATE TABLE strategy_state (
    run_id text NOT NULL,
    ticker text NOT NULL,
    last_sequence_number bigint,
    snapshot jsonb,
    PRIMARY KEY (run_id, ticker)
);

CREATE TABLE strategy_identity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    account_id text NOT NULL,
    group_id text NOT NULL,
    strategy_id text NOT NULL,
    service_name text NOT NULL
);
