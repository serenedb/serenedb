-- HistogramShort task=otel_increase pr=5608 samples=8
SELECT count(delta), sum(delta[1]), sum(delta[2]), sum(delta[3])
FROM (SELECT otel_increase(buckets, ts) AS delta FROM otel_samples GROUP BY short_series) s;
-- HistogramLong task=otel_increase pr=5608 samples=4096
SELECT count(delta), sum(delta[1]), sum(delta[2]), sum(delta[3])
FROM (SELECT otel_increase(buckets, ts) AS delta FROM otel_samples GROUP BY long_series) s;
-- OtelSingle task=otel_parse_logs pr=5609 records_per_resource=1
SELECT count(*), sum(strlen(service_name)), sum(strlen(scope_name)),
       sum(strlen(resource_attributes::TEXT)), sum(strlen(scope_attributes::TEXT)), sum(strlen(body))
FROM otel_parse_logs('{"resourceLogs":[
  {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"inventory-service"}}]},
   "scopeLogs":[{"scope":{"name":"io.grpc.Server"},"logRecords":[
     {"timeUnixNano":"1788868800000000000","body":{"stringValue":"request accepted"}}]}]}' ||
  repeat(',{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout-service"}}]},
            "scopeLogs":[{"scope":{"name":"io.grpc.Client"},"logRecords":[
              {"timeUnixNano":"1788868800000000001","body":{"stringValue":"request completed"}}]}]}', 4095) || ']}');
-- OtelShared task=otel_parse_logs pr=5609 records_per_resource=4096
SELECT count(*), sum(strlen(service_name)), sum(strlen(scope_name)),
       sum(strlen(resource_attributes::TEXT)), sum(strlen(scope_attributes::TEXT)), sum(strlen(body))
FROM otel_parse_logs('{"resourceLogs":[{
  "resource":{"attributes":[
    {"key":"service.name","value":{"stringValue":"checkout-service"}},
    {"key":"deployment.environment.name","value":{"stringValue":"production"}},
    {"key":"k8s.pod.name","value":{"stringValue":"checkout-service-68769cd585-bsrpq"}},
    {"key":"k8s.pod.annotation","value":{"stringValue":"' || repeat('x', 890) || '"}}]},
  "schemaUrl":"https://opentelemetry.io/schemas/1.30.0",
  "scopeLogs":[{
    "scope":{"name":"io.grpc.Client","version":"1.62.2",
             "attributes":[{"key":"library.stability","value":{"stringValue":"stable"}}]},
    "schemaUrl":"https://opentelemetry.io/schemas/1.30.0",
    "logRecords":[{"timeUnixNano":"1788868800000000000","body":{"stringValue":"request accepted"}}' ||
      repeat(',{"timeUnixNano":"1788868800000000001","body":{"stringValue":"request completed"}}', 4095) || ']}]}]}');
-- OtelBodies task=otel_parse_logs pr=5609 records_per_resource=4096
SELECT count(*), sum(strlen(body)), sum(strlen(log_attributes::TEXT))
FROM otel_parse_logs('{"resourceLogs":[{"scopeLogs":[{"logRecords":[' ||
  repeat('{"timeUnixNano":"1788868800000000000",
           "body":{"stringValue":"connection reset by peer while fetching the shopping cart"},
           "attributes":[{"key":"http.status_code","value":{"intValue":"502"}},
                         {"key":"http.method","value":{"stringValue":"GET"}}]},
          {"timeUnixNano":"1788868800000000001",
           "body":{"kvlistValue":{"values":[{"key":"event","value":{"stringValue":"cart.checkout"}},
                                           {"key":"amount","value":{"doubleValue":12.5}}]}},
           "attributes":[{"key":"http.route","value":{"stringValue":"/checkout/{id}"}}]},', 2047) ||
  '{"timeUnixNano":"1788868800000000002","body":{"stringValue":"request accepted"}},
   {"timeUnixNano":"1788868800000000003","body":{"bytesValue":"YWJjZGVmZ2hpamtsbW5vcA=="}}]}]}]}');
