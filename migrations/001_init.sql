CREATE TABLE IF NOT EXISTS access_logs (
    id         BIGSERIAL PRIMARY KEY,
    timestamp  TIMESTAMPTZ NOT NULL,
    ip         INET        NOT NULL,
    method     VARCHAR(10) NOT NULL,
    path       TEXT        NOT NULL,
    status     SMALLINT    NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_access_logs_timestamp ON access_logs (timestamp);
CREATE INDEX IF NOT EXISTS idx_access_logs_status ON access_logs (status);

CREATE TABLE IF NOT EXISTS processed_kafka_messages (
    kafka_topic     TEXT        NOT NULL,
    kafka_partition INTEGER     NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);
