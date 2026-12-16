////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "otel/protobuf.h"

#include <absl/strings/escaping.h>
#include <simdutf.h>

#include <cstdint>
#include <iresearch/formats/protobuf.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// Wire format:      https://protobuf.dev/programming-guides/encoding/
// Message schemas:  https://github.com/open-telemetry/opentelemetry-proto
namespace sdb::otel {
namespace {

using duckdb::ProtobufReader;

template<typename Field>
constexpr uint32_t Tag(Field field) {
  return std::to_underlying(field);
}

std::string_view Text(ProtobufReader& reader) { return reader.ReadView(); }

std::string_view ReadHexId(ProtobufReader& reader, ValueArena& arena) {
  const auto raw = reader.ReadView();
  if (raw.empty() || raw.find_first_not_of('\0') == std::string_view::npos) {
    return {};
  }
  char* out = arena.AllocateText(raw.size() * 2);
  absl::BytesToHexStringInternal(
    reinterpret_cast<const unsigned char*>(raw.data()), out, raw.size());
  return {out, raw.size() * 2};
}

template<typename T, typename Packed, typename Single>
void ReadRepeated(ProtobufReader& reader, duckdb::ArenaSpan<T>& out,
                  ValueArena& arena, Packed packed, Single single) {
  if (reader.WireType() == duckdb::ProtobufWireType::LENGTH_DELIMITED) {
    const auto items = packed(reader);
    arena.Reserve(out, items.size());
    for (const auto item : items) {
      arena.Append(out) = item;
    }
    return;
  }
  arena.Append(out) = single(reader);
}

void ReadUint64s(ProtobufReader& reader, duckdb::ArenaSpan<uint64_t>& out,
                 ValueArena& arena) {
  ReadRepeated(
    reader, out, arena, [](ProtobufReader& r) { return r.ReadPackedUint64(); },
    [](ProtobufReader& r) { return r.ReadUint64(); });
}

void ReadFixed64s(ProtobufReader& reader, duckdb::ArenaSpan<uint64_t>& out,
                  ValueArena& arena) {
  ReadRepeated(
    reader, out, arena, [](ProtobufReader& r) { return r.ReadPackedFixed64(); },
    [](ProtobufReader& r) { return r.ReadFixed64(); });
}

void ReadDoubles(ProtobufReader& reader, duckdb::ArenaSpan<double>& out,
                 ValueArena& arena) {
  ReadRepeated(
    reader, out, arena, [](ProtobufReader& r) { return r.ReadPackedDouble(); },
    [](ProtobufReader& r) { return r.ReadDouble(); });
}

// Makes room for every field of a tag in a message before it is decoded, so a
// list does not move and what its elements point to stays in decode order.
template<typename T>
void ReserveFields(ProtobufReader reader, uint32_t tag,
                   duckdb::ArenaSpan<T>& list, ValueArena& arena) {
  size_t count = 0;
  while (reader.Next()) {
    count += reader.Tag() == tag;
    reader.Skip();
  }
  arena.Reserve(list, count);
}

std::string_view Base64(std::string_view raw, ValueArena& arena) {
  char* out = arena.AllocateText(
    simdutf::base64_length_from_binary(raw.size(), simdutf::base64_default));
  return {out, simdutf::binary_to_base64(raw.data(), raw.size(), out,
                                         simdutf::base64_default)};
}

AnyValue* DecodeAnyValue(ProtobufReader reader, ValueArena& arena);

void DecodeKeyValue(ProtobufReader reader, KeyValue& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<KeyValueTag>(reader.Tag())) {
      case KeyValueTag::Key:
        out.key = Text(reader);
        break;
      case KeyValueTag::Value:
        out.value = DecodeAnyValue(reader.ReadMessage(), arena);
        break;
      default:
        reader.Skip();
    }
  }
}

KeyValueList DecodeKeyValueList(ProtobufReader reader, ValueArena& arena) {
  KeyValueList out;
  while (reader.Next()) {
    if (reader.Tag() == Tag(KeyValueListTag::Values)) {
      DecodeKeyValue(reader.ReadMessage(), arena.Append(out), arena);
    } else {
      reader.Skip();
    }
  }
  return out;
}

AnyValue* DecodeAnyValue(ProtobufReader reader, ValueArena& arena) {
  AnyValue* out = arena.Make();
  while (reader.Next()) {
    switch (static_cast<AnyValueTag>(reader.Tag())) {
      case AnyValueTag::StringValue:
        out->value = Text(reader);
        break;
      case AnyValueTag::BoolValue:
        out->value = reader.ReadBool();
        break;
      case AnyValueTag::IntValue:
        out->value = reader.ReadInt64();
        break;
      case AnyValueTag::DoubleValue:
        out->value = reader.ReadDouble();
        break;
      case AnyValueTag::ArrayValue: {
        ArrayValue array;
        ProtobufReader values = reader.ReadMessage();
        while (values.Next()) {
          if (values.Tag() == Tag(ArrayValueTag::Values)) {
            arena.Append(array.values) =
              DecodeAnyValue(values.ReadMessage(), arena);
          } else {
            values.Skip();
          }
        }
        out->value = std::move(array);
        break;
      }
      case AnyValueTag::KvlistValue:
        out->value = KvlistValue{
          .values = DecodeKeyValueList(reader.ReadMessage(), arena)};
        break;
      case AnyValueTag::BytesValue:
        out->value = BytesValue{.data = Base64(reader.ReadView(), arena)};
        break;
      default:
        reader.Skip();
    }
  }
  return out;
}

void DecodeResource(ProtobufReader reader, Resource& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<ResourceTag>(reader.Tag())) {
      case ResourceTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case ResourceTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeScope(ProtobufReader reader, InstrumentationScope& out,
                 ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<InstrumentationScopeTag>(reader.Tag())) {
      case InstrumentationScopeTag::Name:
        out.name = Text(reader);
        break;
      case InstrumentationScopeTag::Version:
        out.version = Text(reader);
        break;
      case InstrumentationScopeTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case InstrumentationScopeTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeLogRecord(ProtobufReader reader, LogRecord& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<LogRecordTag>(reader.Tag())) {
      case LogRecordTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case LogRecordTag::SeverityNumber:
        out.severity_number = static_cast<SeverityNumber>(reader.ReadEnum());
        break;
      case LogRecordTag::SeverityText:
        out.severity_text = Text(reader);
        break;
      case LogRecordTag::Body:
        out.body = DecodeAnyValue(reader.ReadMessage(), arena);
        break;
      case LogRecordTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case LogRecordTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      case LogRecordTag::Flags:
        out.flags = reader.ReadFixed32();
        break;
      case LogRecordTag::TraceId:
        out.trace_id.hex = ReadHexId(reader, arena);
        break;
      case LogRecordTag::SpanId:
        out.span_id.hex = ReadHexId(reader, arena);
        break;
      case LogRecordTag::ObservedTimeUnixNano:
        out.observed_time_unix_nano = reader.ReadFixed64();
        break;
      case LogRecordTag::EventName:
        out.event_name = Text(reader);
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeSpanEvent(ProtobufReader reader, SpanEvent& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<SpanEventTag>(reader.Tag())) {
      case SpanEventTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case SpanEventTag::Name:
        out.name = Text(reader);
        break;
      case SpanEventTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case SpanEventTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeSpanLink(ProtobufReader reader, SpanLink& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<SpanLinkTag>(reader.Tag())) {
      case SpanLinkTag::TraceId:
        out.trace_id.hex = ReadHexId(reader, arena);
        break;
      case SpanLinkTag::SpanId:
        out.span_id.hex = ReadHexId(reader, arena);
        break;
      case SpanLinkTag::TraceState:
        out.trace_state = Text(reader);
        break;
      case SpanLinkTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case SpanLinkTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      case SpanLinkTag::Flags:
        out.flags = reader.ReadFixed32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeStatus(ProtobufReader reader, Status& out) {
  while (reader.Next()) {
    switch (static_cast<StatusTag>(reader.Tag())) {
      case StatusTag::Message:
        out.message = Text(reader);
        break;
      case StatusTag::Code:
        out.code = static_cast<StatusCode>(reader.ReadEnum());
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeSpan(ProtobufReader reader, Span& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<SpanTag>(reader.Tag())) {
      case SpanTag::TraceId:
        out.trace_id.hex = ReadHexId(reader, arena);
        break;
      case SpanTag::SpanId:
        out.span_id.hex = ReadHexId(reader, arena);
        break;
      case SpanTag::TraceState:
        out.trace_state = Text(reader);
        break;
      case SpanTag::ParentSpanId:
        out.parent_span_id.hex = ReadHexId(reader, arena);
        break;
      case SpanTag::Name:
        out.name = Text(reader);
        break;
      case SpanTag::Kind:
        out.kind = static_cast<SpanKind>(reader.ReadEnum());
        break;
      case SpanTag::StartTimeUnixNano:
        out.start_time_unix_nano = reader.ReadFixed64();
        break;
      case SpanTag::EndTimeUnixNano:
        out.end_time_unix_nano = reader.ReadFixed64();
        break;
      case SpanTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case SpanTag::DroppedAttributesCount:
        out.dropped_attributes_count = reader.ReadUint32();
        break;
      case SpanTag::Events:
        DecodeSpanEvent(reader.ReadMessage(), arena.Append(out.events), arena);
        break;
      case SpanTag::DroppedEventsCount:
        out.dropped_events_count = reader.ReadUint32();
        break;
      case SpanTag::Links:
        DecodeSpanLink(reader.ReadMessage(), arena.Append(out.links), arena);
        break;
      case SpanTag::DroppedLinksCount:
        out.dropped_links_count = reader.ReadUint32();
        break;
      case SpanTag::Status:
        DecodeStatus(reader.ReadMessage(), out.status);
        break;
      case SpanTag::Flags:
        out.flags = reader.ReadFixed32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeExemplar(ProtobufReader reader, Exemplar& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<ExemplarTag>(reader.Tag())) {
      case ExemplarTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case ExemplarTag::AsDouble:
        out.value = reader.ReadDouble();
        break;
      case ExemplarTag::SpanId:
        out.span_id.hex = ReadHexId(reader, arena);
        break;
      case ExemplarTag::TraceId:
        out.trace_id.hex = ReadHexId(reader, arena);
        break;
      case ExemplarTag::AsInt:
        out.value = reader.ReadSfixed64();
        break;
      case ExemplarTag::FilteredAttributes:
        DecodeKeyValue(reader.ReadMessage(),
                       arena.Append(out.filtered_attributes), arena);
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeNumberDataPoint(ProtobufReader reader, NumberDataPoint& out,
                           ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<NumberDataPointTag>(reader.Tag())) {
      case NumberDataPointTag::StartTimeUnixNano:
        out.start_time_unix_nano = reader.ReadFixed64();
        break;
      case NumberDataPointTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case NumberDataPointTag::AsDouble:
        out.value = reader.ReadDouble();
        break;
      case NumberDataPointTag::Exemplars:
        DecodeExemplar(reader.ReadMessage(), arena.Append(out.exemplars),
                       arena);
        break;
      case NumberDataPointTag::AsInt:
        out.value = reader.ReadSfixed64();
        break;
      case NumberDataPointTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case NumberDataPointTag::Flags:
        out.flags = reader.ReadUint32();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeHistogramDataPoint(ProtobufReader reader, HistogramDataPoint& out,
                              ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<HistogramDataPointTag>(reader.Tag())) {
      case HistogramDataPointTag::StartTimeUnixNano:
        out.start_time_unix_nano = reader.ReadFixed64();
        break;
      case HistogramDataPointTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case HistogramDataPointTag::Count:
        out.count = reader.ReadFixed64();
        break;
      case HistogramDataPointTag::Sum:
        out.sum = reader.ReadDouble();
        break;
      case HistogramDataPointTag::BucketCounts:
        ReadFixed64s(reader, out.bucket_counts, arena);
        break;
      case HistogramDataPointTag::ExplicitBounds:
        ReadDoubles(reader, out.explicit_bounds, arena);
        break;
      case HistogramDataPointTag::Exemplars:
        DecodeExemplar(reader.ReadMessage(), arena.Append(out.exemplars),
                       arena);
        break;
      case HistogramDataPointTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case HistogramDataPointTag::Flags:
        out.flags = reader.ReadUint32();
        break;
      case HistogramDataPointTag::Min:
        out.min = reader.ReadDouble();
        break;
      case HistogramDataPointTag::Max:
        out.max = reader.ReadDouble();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeExponentialBuckets(ProtobufReader reader,
                              ExponentialHistogramBuckets& out,
                              ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<ExponentialHistogramBucketsTag>(reader.Tag())) {
      case ExponentialHistogramBucketsTag::Offset:
        out.offset = reader.ReadSint32();
        break;
      case ExponentialHistogramBucketsTag::BucketCounts:
        ReadUint64s(reader, out.bucket_counts, arena);
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeExponentialHistogramDataPoint(ProtobufReader reader,
                                         ExponentialHistogramDataPoint& out,
                                         ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<ExponentialHistogramDataPointTag>(reader.Tag())) {
      case ExponentialHistogramDataPointTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case ExponentialHistogramDataPointTag::StartTimeUnixNano:
        out.start_time_unix_nano = reader.ReadFixed64();
        break;
      case ExponentialHistogramDataPointTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case ExponentialHistogramDataPointTag::Count:
        out.count = reader.ReadFixed64();
        break;
      case ExponentialHistogramDataPointTag::Sum:
        out.sum = reader.ReadDouble();
        break;
      case ExponentialHistogramDataPointTag::Scale:
        out.scale = reader.ReadSint32();
        break;
      case ExponentialHistogramDataPointTag::ZeroCount:
        out.zero_count = reader.ReadFixed64();
        break;
      case ExponentialHistogramDataPointTag::Positive:
        DecodeExponentialBuckets(reader.ReadMessage(), out.positive, arena);
        break;
      case ExponentialHistogramDataPointTag::Negative:
        DecodeExponentialBuckets(reader.ReadMessage(), out.negative, arena);
        break;
      case ExponentialHistogramDataPointTag::Flags:
        out.flags = reader.ReadUint32();
        break;
      case ExponentialHistogramDataPointTag::Exemplars:
        DecodeExemplar(reader.ReadMessage(), arena.Append(out.exemplars),
                       arena);
        break;
      case ExponentialHistogramDataPointTag::Min:
        out.min = reader.ReadDouble();
        break;
      case ExponentialHistogramDataPointTag::Max:
        out.max = reader.ReadDouble();
        break;
      case ExponentialHistogramDataPointTag::ZeroThreshold:
        out.zero_threshold = reader.ReadDouble();
        break;
      default:
        reader.Skip();
    }
  }
}

void DecodeSummaryDataPoint(ProtobufReader reader, SummaryDataPoint& out,
                            ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<SummaryDataPointTag>(reader.Tag())) {
      case SummaryDataPointTag::StartTimeUnixNano:
        out.start_time_unix_nano = reader.ReadFixed64();
        break;
      case SummaryDataPointTag::TimeUnixNano:
        out.time_unix_nano = reader.ReadFixed64();
        break;
      case SummaryDataPointTag::Count:
        out.count = reader.ReadFixed64();
        break;
      case SummaryDataPointTag::Sum:
        out.sum = reader.ReadDouble();
        break;
      case SummaryDataPointTag::QuantileValues: {
        auto& quantile = arena.Append(out.quantile_values);
        ProtobufReader inner = reader.ReadMessage();
        while (inner.Next()) {
          switch (static_cast<SummaryQuantileValueTag>(inner.Tag())) {
            case SummaryQuantileValueTag::Quantile:
              quantile.quantile = inner.ReadDouble();
              break;
            case SummaryQuantileValueTag::Value:
              quantile.value = inner.ReadDouble();
              break;
            default:
              inner.Skip();
          }
        }
        break;
      }
      case SummaryDataPointTag::Attributes:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.attributes),
                       arena);
        break;
      case SummaryDataPointTag::Flags:
        out.flags = reader.ReadUint32();
        break;
      default:
        reader.Skip();
    }
  }
}

template<typename Point, typename DecodeOne>
void DecodePoints(ProtobufReader reader, duckdb::ArenaSpan<Point>& points,
                  AggregationTemporality* temporality, bool* is_monotonic,
                  ValueArena& arena, DecodeOne decode_one) {
  ReserveFields(reader, Tag(MetricShapeTag::DataPoints), points, arena);
  while (reader.Next()) {
    if (reader.Tag() == Tag(MetricShapeTag::DataPoints)) {
      decode_one(reader.ReadMessage(), arena.Append(points), arena);
    } else if (reader.Tag() == Tag(MetricShapeTag::AggregationTemporality) &&
               temporality != nullptr) {
      *temporality = static_cast<AggregationTemporality>(reader.ReadEnum());
    } else if (reader.Tag() == Tag(MetricShapeTag::IsMonotonic) &&
               is_monotonic != nullptr) {
      *is_monotonic = reader.ReadBool();
    } else {
      reader.Skip();
    }
  }
}

void DecodeMetric(ProtobufReader reader, Metric& out, ValueArena& arena) {
  while (reader.Next()) {
    switch (static_cast<MetricTag>(reader.Tag())) {
      case MetricTag::Name:
        out.name = Text(reader);
        break;
      case MetricTag::Description:
        out.description = Text(reader);
        break;
      case MetricTag::Unit:
        out.unit = Text(reader);
        break;
      case MetricTag::Gauge: {
        Gauge gauge;
        DecodePoints(reader.ReadMessage(), gauge.data_points, nullptr, nullptr,
                     arena, DecodeNumberDataPoint);
        out.data = std::move(gauge);
        break;
      }
      case MetricTag::Sum: {
        Sum sum;
        DecodePoints(reader.ReadMessage(), sum.data_points,
                     &sum.aggregation_temporality, &sum.is_monotonic, arena,
                     DecodeNumberDataPoint);
        out.data = std::move(sum);
        break;
      }
      case MetricTag::Histogram: {
        Histogram histogram;
        DecodePoints(reader.ReadMessage(), histogram.data_points,
                     &histogram.aggregation_temporality, nullptr, arena,
                     DecodeHistogramDataPoint);
        out.data = std::move(histogram);
        break;
      }
      case MetricTag::ExponentialHistogram: {
        ExponentialHistogram exponential;
        DecodePoints(reader.ReadMessage(), exponential.data_points,
                     &exponential.aggregation_temporality, nullptr, arena,
                     DecodeExponentialHistogramDataPoint);
        out.data = std::move(exponential);
        break;
      }
      case MetricTag::Summary: {
        Summary summary;
        DecodePoints(reader.ReadMessage(), summary.data_points, nullptr,
                     nullptr, arena, DecodeSummaryDataPoint);
        out.data = std::move(summary);
        break;
      }
      case MetricTag::Metadata:
        DecodeKeyValue(reader.ReadMessage(), arena.Append(out.metadata), arena);
        break;
      default:
        reader.Skip();
    }
  }
}

template<typename Record, typename DecodeOne>
void DecodeRequest(std::string_view wire, ExportRequest<Record>& out,
                   DecodeOne decode_one) {
  ProtobufReader reader{wire.data(), wire.size()};
  ReserveFields(reader, Tag(ExportRequestTag::ResourceRecords), out.resources,
                out.arena);
  while (reader.Next()) {
    if (reader.Tag() != Tag(ExportRequestTag::ResourceRecords)) {
      reader.Skip();
      continue;
    }
    auto& resource_records = out.arena.Append(out.resources);
    ProtobufReader resource_reader = reader.ReadMessage();
    ReserveFields(resource_reader, Tag(ResourceRecordsTag::ScopeRecords),
                  resource_records.scopes, out.arena);
    while (resource_reader.Next()) {
      switch (static_cast<ResourceRecordsTag>(resource_reader.Tag())) {
        case ResourceRecordsTag::Resource:
          DecodeResource(resource_reader.ReadMessage(),
                         resource_records.resource, out.arena);
          break;
        case ResourceRecordsTag::ScopeRecords: {
          auto& scope_records = out.arena.Append(resource_records.scopes);
          ProtobufReader scope_reader = resource_reader.ReadMessage();
          ReserveFields(scope_reader, Tag(ScopeRecordsTag::Records),
                        scope_records.records, out.arena);
          while (scope_reader.Next()) {
            switch (static_cast<ScopeRecordsTag>(scope_reader.Tag())) {
              case ScopeRecordsTag::Scope:
                DecodeScope(scope_reader.ReadMessage(), scope_records.scope,
                            out.arena);
                break;
              case ScopeRecordsTag::Records:
                decode_one(scope_reader.ReadMessage(),
                           out.arena.Append(scope_records.records), out.arena);
                break;
              case ScopeRecordsTag::SchemaUrl:
                scope_records.schema_url = Text(scope_reader);
                break;
              default:
                scope_reader.Skip();
            }
          }
          break;
        }
        case ResourceRecordsTag::SchemaUrl:
          resource_records.schema_url = Text(resource_reader);
          break;
        default:
          resource_reader.Skip();
      }
    }
  }
}

template<typename Request, typename DecodeOne>
void Decode(std::string_view wire, Request& out, std::string_view what,
            DecodeOne decode_one) {
  try {
    DecodeRequest(wire, out, decode_one);
  } catch (const irs::SqlException& error) {
    if (error.Error().errcode != ERRCODE_INVALID_BINARY_REPRESENTATION) {
      throw;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("OTLP/protobuf: malformed ", what, ": ", error.Message()));
  }
}

}  // namespace

void DecodeLogsRequest(std::string_view wire, ExportLogsRequest& out) {
  Decode(wire, out, "ExportLogsServiceRequest", DecodeLogRecord);
}

void DecodeTracesRequest(std::string_view wire, ExportTracesRequest& out) {
  Decode(wire, out, "ExportTraceServiceRequest", DecodeSpan);
}

void DecodeMetricsRequest(std::string_view wire, ExportMetricsRequest& out) {
  Decode(wire, out, "ExportMetricsServiceRequest", DecodeMetric);
}

}  // namespace sdb::otel
