-- RailGuard database schema. Safe to run many times (IF NOT EXISTS).
-- The consumers run this automatically on startup, so it works the same on local Postgres and Supabase.

-- Part 3: one row per sensor reading. Columns mirror the Kafka event exactly.
CREATE TABLE IF NOT EXISTS apu_readings (
    event_id          UUID PRIMARY KEY,               -- unique id from the producer; also stops duplicates
    event_time        TIMESTAMP        NOT NULL,      -- when the sensor took the reading (2020, metro local time)
    ingest_time       TIMESTAMPTZ      NOT NULL,      -- when our producer sent it
    stored_at         TIMESTAMPTZ      NOT NULL DEFAULT now(),  -- when this consumer wrote it
    unit_id           TEXT             NOT NULL,
    compressor_state  TEXT             NOT NULL CHECK (compressor_state IN ('off', 'offload', 'loading')),
    -- analogue sensors
    tp2               DOUBLE PRECISION,               -- bar, compressor pressure
    tp3               DOUBLE PRECISION,               -- bar, pneumatic panel pressure
    h1                DOUBLE PRECISION,               -- bar
    dv_pressure       DOUBLE PRECISION,               -- bar
    reservoirs        DOUBLE PRECISION,               -- bar
    oil_temp          DOUBLE PRECISION,               -- °C
    motor_current     DOUBLE PRECISION,               -- A
    -- digital (0/1) signals
    comp              SMALLINT,
    dv_electric       SMALLINT,
    towers            SMALLINT,
    mpg               SMALLINT,
    lps               SMALLINT,
    pressure_switch   SMALLINT,
    oil_level         SMALLINT,
    caudal_impulses   SMALLINT
);

-- The dashboard always asks for "the latest N readings", so index by time.
CREATE INDEX IF NOT EXISTS idx_apu_readings_event_time ON apu_readings (event_time DESC);
-- ...and for "what was stored most recently" (the dashboard's notion of now).
CREATE INDEX IF NOT EXISTS idx_apu_readings_stored_at ON apu_readings (stored_at DESC);

-- Part 4: one health snapshot per compressor per sensor-minute (rolling 10-minute window).
CREATE TABLE IF NOT EXISTS apu_health (
    unit_id            TEXT             NOT NULL,
    window_end         TIMESTAMP        NOT NULL,     -- sensor time at the end of the 10-minute window
    readings           INTEGER          NOT NULL,     -- how many readings were in the window
    loading_share      DOUBLE PRECISION NOT NULL,     -- 0..1, share of readings with the compressor loading
    off_share          DOUBLE PRECISION NOT NULL,
    avg_tp2            DOUBLE PRECISION,
    avg_tp3            DOUBLE PRECISION,
    avg_oil_temp       DOUBLE PRECISION,
    max_oil_temp       DOUBLE PRECISION,
    avg_motor_current  DOUBLE PRECISION,
    status             TEXT             NOT NULL CHECK (status IN ('NORMAL', 'WARNING', 'AIR_LEAK')),
    computed_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (unit_id, window_end)
);

-- Part 4: alerts raised when the status goes into or out of AIR_LEAK.
CREATE TABLE IF NOT EXISTS apu_alerts (
    alert_id       UUID PRIMARY KEY,
    unit_id        TEXT             NOT NULL,
    alert_time     TIMESTAMP        NOT NULL,         -- sensor time when it fired
    alert_type     TEXT             NOT NULL,         -- AIR_LEAK_SUSPECTED or RECOVERED
    severity       TEXT             NOT NULL,
    loading_share  DOUBLE PRECISION,
    avg_oil_temp   DOUBLE PRECISION,
    message        TEXT,
    created_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    UNIQUE (unit_id, alert_time, alert_type)
);

-- Bonus: one anomaly-model score per compressor per sensor-minute.
CREATE TABLE IF NOT EXISTS apu_anomaly (
    unit_id         TEXT             NOT NULL,
    minute          TIMESTAMP        NOT NULL,     -- sensor time
    score           DOUBLE PRECISION NOT NULL,     -- Isolation Forest score, higher = more unusual
    smoothed_score  DOUBLE PRECISION NOT NULL,     -- 15-minute rolling median of score
    threshold       DOUBLE PRECISION NOT NULL,     -- 99.5th percentile of training scores
    is_anomaly      BOOLEAN          NOT NULL,     -- smoothed_score > threshold
    minutes_over    INTEGER          NOT NULL,     -- consecutive minutes over the threshold so far
    computed_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (unit_id, minute)
);
