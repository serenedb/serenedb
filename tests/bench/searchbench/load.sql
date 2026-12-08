SET preserve_insertion_order = false;

INSERT INTO otel_logs_idx SELECT * FROM otel_logs;
