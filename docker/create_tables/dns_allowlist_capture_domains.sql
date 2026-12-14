CREATE TABLE IF NOT EXISTS dns_allowlist_capture_domains (
    capture_name String,
    window_start_us Int64,
    window_end_us Int64,
    domain String
)
ENGINE = ReplacingMergeTree
ORDER BY (capture_name, window_start_us, window_end_us, domain);
