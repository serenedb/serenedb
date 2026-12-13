VACUUM (FLUSH_TABLE) otel_logs_idx;
SET sdb_compact_target_segments = 8;
VACUUM (COMPACT_TABLE) otel_logs_idx;
