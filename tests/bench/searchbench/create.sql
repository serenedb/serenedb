CREATE TEXT SEARCH DICTIONARY en AS split_by_non_alpha(case := 'lower') WITH (frequency, norm, position);

CREATE VIEW otel_logs AS
SELECT
    timestamp AS Timestamp,
    traceid AS TraceId,
    spanid AS SpanId,
    traceflags AS TraceFlags,
    severityText AS SeverityText,
    severityNumber::INTEGER AS SeverityNumber,
    serviceName AS ServiceName,
    body AS Body,
    resourceschemaurl AS ResourceSchemaUrl,
    resourceattributes AS ResourceAttributes,
    scopeschemaurl AS ScopeSchemaUrl,
    scopename AS ScopeName,
    scopeversion AS ScopeVersion,
    scopeattributes AS ScopeAttributes,
    logattributes AS LogAttributes
FROM read_parquet({{files}});

CREATE TABLE otel_logs_idx
WITH (
    compaction_interval = 0,
    optimize_top_k = 'bm25(1.2, 0.75)'
) AS
SELECT * FROM otel_logs WHERE false;

CREATE INDEX otel_logs_search_inv ON otel_logs_idx USING inverted(Body en);
