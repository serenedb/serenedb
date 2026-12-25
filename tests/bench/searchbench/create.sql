CREATE TEXT SEARCH DICTIONARY en AS split_by_non_alpha(case := 'lower') WITH (frequency, norm, position);

CREATE VIEW otel_logs AS
SELECT
    "Timestamp" AS Timestamp,
    "TraceId" AS TraceId,
    "SpanId" AS SpanId,
    "TraceFlags" AS TraceFlags,
    "SeverityText" AS SeverityText,
    "SeverityNumber"::INTEGER AS SeverityNumber,
    "ServiceName" AS ServiceName,
    "Body" AS Body,
    "ResourceSchemaUrl" AS ResourceSchemaUrl,
    "ResourceAttributes" AS ResourceAttributes,
    "ScopeSchemaUrl" AS ScopeSchemaUrl,
    "ScopeName" AS ScopeName,
    "ScopeVersion" AS ScopeVersion,
    "ScopeAttributes" AS ScopeAttributes,
    "LogAttributes" AS LogAttributes
FROM read_parquet({{files}});

CREATE TABLE otel_logs_idx
WITH (
    compaction_interval = 0,
    optimize_top_k = 'bm25(1.2, 0.75)'
) AS
SELECT * FROM otel_logs WHERE false;

CREATE INDEX otel_logs_search_inv ON otel_logs_idx USING inverted(Body en);
