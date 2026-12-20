CREATE TABLE IF NOT EXISTS server_log_to_logline (
    message_id UUID NOT NULL,
    logline_id UUID NOT NULL,
    timestamp DateTime64(6) DEFAULT now64(6)
)
ENGINE = MergeTree
ORDER BY (timestamp, message_id, logline_id)
PARTITION BY toDate(timestamp)
TTL toDateTime(timestamp) + INTERVAL 6 HOUR;
