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

#include "connector/functions/es_doc.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <cmath>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/time.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/vector_buffer.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>

#include "connector/common.h"
#include "connector/functions/es_common.h"
#include "pg/connection_context.h"

namespace sdb::connector {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowFieldParseError(
  std::string_view index, std::string_view field, std::string_view expected) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse field [", field, "] for index [",
                          index, "]: expected ", expected));
}

[[noreturn]] IRS_NO_INLINE void ThrowMalformedDocument(std::string_view index) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("malformed document for index [", index, "]"));
}

template<typename T>
bool ParseText(std::string_view text, T& out) {
  return duckdb::TextParse::Number<duckdb::TextForm::DuckDBStrict>(
           text.data(), text.size(), text.data() + text.size(), '.', out)
    .Ok();
}

// ES default coercion: numeric fields accept JSON strings ("42") and
// truncate floating points; real corpora (e.g. rally's pmc) depend on it.
int64_t CoerceInt64(simdjson::ondemand::value& value, const EsFieldValue& read,
                    std::string_view index, std::string_view field,
                    std::string_view expected) {
  double d = 0;
  if (read.type == simdjson::ondemand::json_type::number) {
    // One scan of the number, whichever of the three shapes it turns out to be.
    simdjson::ondemand::number parsed;
    if (value.get_number().get(parsed) != simdjson::SUCCESS ||
        parsed.is_uint64()) {
      ThrowFieldParseError(index, field, expected);
    }
    if (parsed.is_int64()) {
      return parsed.get_int64();
    }
    d = parsed.get_double();
  } else if (read.type == simdjson::ondemand::json_type::string) {
    if (int64_t v = 0; ParseText(read.text, v)) {
      return v;
    }
    if (read.text.find_first_of(".eE") == std::string_view::npos ||
        !ParseText(read.text, d)) {
      ThrowFieldParseError(index, field, expected);
    }
  } else {
    ThrowFieldParseError(index, field, "an integer");
  }
  if (!(d >= -0x1p63 && d < 0x1p63)) {
    ThrowFieldParseError(index, field, expected);
  }
  return static_cast<int64_t>(d);
}

double CoerceDouble(simdjson::ondemand::value& value, const EsFieldValue& read,
                    std::string_view index, std::string_view field) {
  if (read.type == simdjson::ondemand::json_type::number) {
    if (double v = 0; value.get_double().get(v) == simdjson::SUCCESS) {
      return v;
    }
  } else if (read.type == simdjson::ondemand::json_type::string) {
    if (double v = 0; ParseText(read.text, v)) {
      return v;
    }
  }
  ThrowFieldParseError(index, field, "a number");
}

constexpr int64_t kFirstDateYear = 1000;
constexpr int64_t kLastDateYear = 9999;

struct ParsedDate {
  EsDateForm form = EsDateForm::None;
  duckdb::timestamp_t value;
  // All the time that the text leaves open.
  duckdb::interval_t step;
};

ParsedDate ParseDate(std::string_view text) {
  using duckdb::Interval;
  const auto digits = [&](size_t count, int32_t& out) {
    if (text.size() < count ||
        !absl::c_all_of(text.substr(0, count), absl::ascii_isdigit)) {
      return false;
    }
    out = 0;
    for (const char c : text.substr(0, count)) {
      out = out * 10 + (c - '0');
    }
    text.remove_prefix(count);
    return true;
  };
  const bool negative = absl::ConsumePrefix(&text, "-");
  ParsedDate out{.step = {.days = 1}};
  int32_t year = 0;
  int32_t month = 1;
  int32_t day = 1;
  if (!digits(4, year)) {
    return {};
  }
  const bool slash = text.starts_with('/');
  const std::string_view separator = slash ? "/" : "-";
  const bool has_month = absl::ConsumePrefix(&text, separator);
  if ((slash && negative) || (has_month && !digits(2, month)) ||
      (!has_month && (negative || !text.empty()))) {
    return {};
  }
  const bool has_day = has_month && absl::ConsumePrefix(&text, separator);
  if ((slash && !has_day) || (has_day && !digits(2, day))) {
    return {};
  }
  year = negative ? -year : year;
  if (!duckdb::Date::IsValid(year, month, day)) {
    return {};
  }
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t micros = 0;
  int32_t offset = 0;
  if (!text.empty()) {
    if (!has_day || !absl::ConsumePrefix(&text, slash ? " " : "T")) {
      return {};
    }
    if (slash || !text.empty()) {
      if (!digits(2, hour)) {
        return {};
      }
      const bool has_minute = absl::ConsumePrefix(&text, ":");
      if (has_minute && !digits(2, minute)) {
        return {};
      }
      const bool has_second = has_minute && absl::ConsumePrefix(&text, ":");
      out.step = {.micros = has_second   ? Interval::MICROS_PER_SEC
                            : has_minute ? Interval::MICROS_PER_MINUTE
                                         : Interval::MICROS_PER_HOUR};
      if ((slash && !has_second) || (has_second && !digits(2, second))) {
        return {};
      }
      if (has_second && !slash &&
          (absl::ConsumePrefix(&text, ".") ||
           absl::ConsumePrefix(&text, ","))) {
        constexpr size_t kMaxFraction = 9;
        size_t given = 0;
        for (int32_t digit = 0; given < kMaxFraction && digits(1, digit);
             ++given) {
          if (given < 6) {
            micros = micros * 10 + digit;
          }
        }
        if (given == 0) {
          return {};
        }
        out.step.micros = given > 3 ? 1 : Interval::MICROS_PER_MSEC;
        for (; given < 6; ++given) {
          micros *= 10;
        }
      }
      if (!slash && !absl::ConsumePrefix(&text, "Z") && !text.empty()) {
        const bool west = text.front() == '-';
        int32_t hours = 0;
        int32_t minutes = 0;
        if ((!west && text.front() != '+') ||
            (text.remove_prefix(1), !digits(2, hours))) {
          return {};
        }
        if (!text.empty()) {
          absl::ConsumePrefix(&text, ":");
          if (!digits(2, minutes)) {
            return {};
          }
        }
        offset = hours * 60 + minutes;
        if (minutes > 59 || offset > 18 * 60) {
          return {};
        }
        offset = west ? -offset : offset;
      }
    }
  }
  if (!text.empty() || hour > 23 || minute > 59 || second > 59) {
    return {};
  }
  const auto local = duckdb::Timestamp::FromDatetime(
    duckdb::Date::FromDate(year, month, day),
    duckdb::Time::FromTime(hour, minute, second, micros));
  out.form = slash       ? EsDateForm::Slash
             : has_month ? EsDateForm::Iso
                         : EsDateForm::Year;
  out.value.value = local.value - offset * Interval::MICROS_PER_MINUTE;
  return out;
}

duckdb::timestamp_t LastOfStep(duckdb::timestamp_t first,
                               duckdb::interval_t step) {
  return first.IsFinite()
           ? duckdb::timestamp_t{duckdb::Interval::Add(first, step).value - 1}
           : first;
}

bool ReadInstant(std::string_view text, duckdb::timestamp_t& out) {
  bool has_offset = false;
  duckdb::string_t zone{nullptr, 0};
  return duckdb::Timestamp::TryConvertTimestampTZ(
           text.data(), text.size(), out, /*use_offset=*/true, has_offset,
           zone) == duckdb::TimestampCastResult::SUCCESS &&
         zone.GetSize() == 0;
}

bool ReadDocDate(std::string_view text, duckdb::timestamp_t& out) {
  if (ReadInstant(text, out)) [[likely]] {
    return true;
  }
  const auto date = EsDateFromText(text);
  if (!date) {
    return false;
  }
  out = date->first;
  return true;
}

IRS_NO_INLINE std::string_view ScalarText(simdjson::ondemand::value value,
                                          simdjson::ondemand::json_type type,
                                          std::string_view index,
                                          std::string_view field) {
  using JsonType = simdjson::ondemand::json_type;
  const auto token = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  const auto digits = absl::StripPrefix(token, "-");
  if ((type == JsonType::boolean &&
       value.get_bool().error() == simdjson::SUCCESS) ||
      (type == JsonType::number &&
       (value.get_number().error() == simdjson::SUCCESS ||
        (!digits.empty() && digits.front() != '0' &&
         absl::c_all_of(digits, absl::ascii_isdigit))))) {
    return token;
  }
  ThrowFieldParseError(index, field, "a string");
}

IRS_FORCE_INLINE EsFieldValue ReadField(simdjson::ondemand::value& value,
                                        std::string_view index,
                                        std::string_view field) {
  EsFieldValue out;
  if (value.type().get(out.type) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a JSON value");
  }
  if (out.type == simdjson::ondemand::json_type::string &&
      value.get_string().get(out.text) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a string");
  }
  return out;
}

IRS_FORCE_INLINE bool WriteField(duckdb::Vector& vec, duckdb::idx_t row,
                                 simdjson::ondemand::value value,
                                 const EsFieldValue& read,
                                 std::string_view index,
                                 std::string_view field) {
  using JsonType = simdjson::ondemand::json_type;
  const auto id = vec.GetType().id();

  if (id != duckdb::LogicalTypeId::VARCHAR &&
      id != duckdb::LogicalTypeId::BOOLEAN && read.type == JsonType::string &&
      read.text.empty()) {
    return false;
  }

  switch (id) {
    case duckdb::LogicalTypeId::VARCHAR: {
      if (read.type != JsonType::string) [[unlikely]] {
        SetString(vec, row, ScalarText(value, read.type, index, field));
        return true;
      }
      SetString(vec, row, read.text);
      return true;
    }
    case duckdb::LogicalTypeId::BIGINT: {
      duckdb::FlatVector::GetDataMutable<int64_t>(vec)[row] =
        CoerceInt64(value, read, index, field, "a 64-bit integer");
      return true;
    }
    case duckdb::LogicalTypeId::INTEGER: {
      constexpr std::string_view kExpected = "a 32-bit integer";
      const int64_t v = CoerceInt64(value, read, index, field, kExpected);
      if (v < std::numeric_limits<int32_t>::min() ||
          v > std::numeric_limits<int32_t>::max()) {
        ThrowFieldParseError(index, field, kExpected);
      }
      duckdb::FlatVector::GetDataMutable<int32_t>(vec)[row] =
        static_cast<int32_t>(v);
      return true;
    }
    case duckdb::LogicalTypeId::DOUBLE: {
      duckdb::FlatVector::GetDataMutable<double>(vec)[row] =
        CoerceDouble(value, read, index, field);
      return true;
    }
    case duckdb::LogicalTypeId::FLOAT: {
      const auto v =
        static_cast<float>(CoerceDouble(value, read, index, field));
      if (!std::isfinite(v)) [[unlikely]] {
        ThrowFieldParseError(index, field, "a finite 32-bit float");
      }
      duckdb::FlatVector::GetDataMutable<float>(vec)[row] = v;
      return true;
    }
    case duckdb::LogicalTypeId::BOOLEAN: {
      if (read.type == JsonType::boolean) {
        bool v = false;
        if (value.get_bool().get(v) != simdjson::SUCCESS) {
          ThrowFieldParseError(index, field, "a boolean");
        }
        duckdb::FlatVector::GetDataMutable<bool>(vec)[row] = v;
        return true;
      }
      if (read.type == JsonType::string &&
          (read.text == "true" || read.text == "false" || read.text.empty())) {
        duckdb::FlatVector::GetDataMutable<bool>(vec)[row] =
          read.text == "true";
        return true;
      }
      ThrowFieldParseError(index, field, "a boolean");
    }
    case duckdb::LogicalTypeId::TIMESTAMP: {
      // ES default date leniency: ISO-8601 (offsets applied, named zones
      // rejected) or epoch milliseconds.
      duckdb::timestamp_t ts;
      if (read.type == JsonType::number) {
        int64_t ms = 0;
        if (value.get_int64().get(ms) != simdjson::SUCCESS) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
        if (ms >= kFirstDateYear && ms <= kLastDateYear) {
          ts = duckdb::Timestamp::FromDatetime(
            duckdb::Date::FromDate(static_cast<int32_t>(ms), 1, 1),
            duckdb::dtime_t{0});
        } else if (!duckdb::Timestamp::TryFromEpochUnits(
                     ms, duckdb::Interval::MICROS_PER_MSEC, ts.value)) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
      } else if (read.type != JsonType::string || !ReadDocDate(read.text, ts)) {
        ThrowFieldParseError(index, field,
                             "an ISO-8601 date or epoch milliseconds");
      }
      duckdb::FlatVector::GetDataMutable<duckdb::timestamp_t>(vec)[row] = ts;
      return true;
    }
    default:
      ThrowFieldParseError(index, field, "a supported type");
  }
}

std::unique_ptr<duckdb::FunctionData> EsDocBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsWriteTarget(context, input, return_types, names);
  if (input.inputs[1].IsNull() || input.inputs[2].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("es_doc id and body cannot be NULL"));
  }
  data->id = input.inputs[1].GetValue<std::string>();
  ValidateEsDocId(data->id);
  const auto& body = data->SetSqlBody(input.inputs[2]);
  if (duckdb::StringValue::Get(body).empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("request body is required"));
  }
  return data;
}

void EsDocExecute(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsWriteBindData>();

  const auto& body = duckdb::StringValue::Get(*data.sql_body);
  utils::JsonParser json;
  if (const auto ec = json.Parse(body); ec != simdjson::SUCCESS) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("failed to parse document for index [", data.index,
                            "]: ", simdjson::error_message(ec)));
  }
  EsFieldOrder fields{};
  WriteEsDocRow(data, fields, json.Document(), data.id, body, output, 0);
  output.SetChildCardinality(1);
}

[[noreturn]] IRS_NO_INLINE void RefuseStrict(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_DEFINITION),
                  ERR_MSG("mapping set to strict, dynamic introduction of [",
                          field, "] within [_doc] is not allowed"));
}

IRS_NO_INLINE void MeetUnmappedField(const EsWriteBindData& bind,
                                     std::string_view field,
                                     simdjson::ondemand::value value) {
  if (bind.dynamic == EsDynamic::Strict) {
    RefuseStrict(field);
  }
  if (HasEsValue(value)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("field [", field, "] of index [", bind.index, "] is not mapped"));
  }
}

}  // namespace

EsDateForm DetectEsDate(std::string_view text) { return ParseDate(text).form; }

EsFieldValue ReadEsField(simdjson::ondemand::value& value,
                         std::string_view index, std::string_view field) {
  return ReadField(value, index, field);
}

bool WriteEsField(duckdb::Vector& vec, duckdb::idx_t row,
                  simdjson::ondemand::value value, const EsFieldValue& read,
                  std::string_view index, std::string_view field) {
  return WriteField(vec, row, value, read, index, field);
}

std::optional<EsDate> EsDateFromEpochMs(int64_t ms) {
  using duckdb::Interval;
  int64_t micros = 0;
  if (!duckdb::Timestamp::TryFromEpochUnits(ms, Interval::MICROS_PER_MSEC,
                                            micros)) {
    return std::nullopt;
  }
  const duckdb::timestamp_t first{micros};
  return EsDate{first,
                LastOfStep(first, {.micros = Interval::MICROS_PER_MSEC})};
}

std::optional<EsDate> EsDateFromText(std::string_view text) {
  constexpr std::string_view kYear = "0000";
  const auto* const end = text.data() + text.size();
  int64_t ms = 0;
  const auto [ptr, ec] = fast_float::from_chars(text.data(), end, ms);
  if (ec == std::errc{} && ptr == end && text.size() != kYear.size()) {
    return EsDateFromEpochMs(ms);
  }
  if (const auto date = ParseDate(text); date.form != EsDateForm::None) {
    return EsDate{date.value, LastOfStep(date.value, date.step)};
  }
  EsDate out;
  if (!ReadInstant(text, out.first)) {
    return std::nullopt;
  }
  out.last = out.first;
  return out;
}

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> binder,
  std::string index, std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = std::make_unique<EsWriteBindData>();
  data->index = std::move(index);

  duckdb::CatalogEntryRetriever own{context};
  auto table =
    FindEsTable(duckdb::AclMode::NoRights,
                binder ? binder->EntryRetriever() : own, data->index);
  if (!table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", data->index, "]"));
  }
  irs::containers::ReserveMore(return_types,
                               table->GetColumns().LogicalColumnCount());
  irs::containers::ReserveMore(names, table->GetColumns().LogicalColumnCount());
  size_t i = 0;
  std::optional<size_t> id;
  std::optional<size_t> source;
  for (const auto& column : table->GetColumns().Logical()) {
    const auto name = column.Name().GetIdentifierName();
    const bool text = column.Type().id() == duckdb::LogicalTypeId::VARCHAR;
    return_types.push_back(column.Type());
    names.emplace_back(name);
    if (text && name == kEsIdColumn) {
      id = i;
    } else if (text && name == kEsSourceColumn) {
      source = i;
    } else {
      data->field_columns.emplace(name, i);
    }
    ++i;
  }
  if (!id || !source) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("table [", data->index,
                            "] cannot store documents: it needs text columns [",
                            kEsIdColumn, "] and [", kEsSourceColumn, "]"));
  }
  data->dynamic = EsDynamicOf(*table);
  data->id_column = *id;
  data->source_column = *source;
  return data;
}

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto& index_arg = input.inputs[0];
  if (index_arg.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("index name cannot be NULL"));
  }
  auto data =
    BindEsWriteTarget(context, input.binder, index_arg.GetValue<std::string>(),
                      return_types, names);
  if (input.ref.bind_info) {
    data->group = &input.ref.bind_info->Cast<EsGroupedSource>().input;
  }
  return data;
}

const EsBulkInput& EsRequest(duckdb::ClientContext& context,
                             const EsWriteBindData& bind,
                             std::string_view function) {
  const auto* request =
    bind.group
      ? bind.group
      : ConnectionContext::Get(context).GetSideChannel<const EsBulkInput>();
  if (!request) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(function, " can only be called by the Elasticsearch API"));
  }
  return *request;
}

void WriteEsDocRow(const EsWriteBindData& bind, EsFieldOrder& fields,
                   simdjson::ondemand::document& doc, std::string_view id,
                   std::string_view source, duckdb::DataChunk& output,
                   duckdb::idx_t row,
                   const std::shared_ptr<const std::string>& storage) {
  SetString(output.data[bind.id_column], row, id);
  auto& sources = output.data[bind.source_column];
  if (storage) {
    if (row == 0) {
      duckdb::StringVector::AddAuxiliaryData(
        sources,
        std::make_unique<duckdb::SharedDataHolder<const std::string>>(storage));
    }
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(sources)[row] =
      duckdb::string_t::Safe(source);
  } else {
    SetString(sources, row, source);
  }

  if (row == 0) {
    const auto count = output.GetCapacity();
    for (const auto& [name, column] : bind.field_columns) {
      duckdb::FlatVector::ValidityMutable(output.data[column])
        .SetAllInvalid(count);
    }
  }

  simdjson::ondemand::object object;
  if (doc.get_object().get(object) != simdjson::SUCCESS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] must be a JSON object"));
  }
  size_t position = 0;
  for (auto field : object) {
    auto& cached = fields[position++ % fields.size()];
    const auto* column = cached;
    simdjson::ondemand::raw_json_string raw;
    if (!column || field.key().get(raw) != simdjson::SUCCESS ||
        !raw.unsafe_is_equal(column->first)) {
      std::string_view key;
      if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
        ThrowMalformedDocument(bind.index);
      }
      const auto it = bind.field_columns.find(key);
      if (it == bind.field_columns.end()) {
        if (bind.dynamic != EsDynamic::False) {
          simdjson::ondemand::value unmapped;
          if (field.value().get(unmapped) != simdjson::SUCCESS) {
            ThrowMalformedDocument(bind.index);
          }
          MeetUnmappedField(bind, key, unmapped);
        }
        continue;
      }
      column = &*it;
      cached =
        key.find_first_of("\\\"") == std::string_view::npos ? column : nullptr;
    }
    simdjson::ondemand::value value;
    if (field.value().get(value) != simdjson::SUCCESS) {
      ThrowMalformedDocument(bind.index);
    }
    if (IsJsonNull(value)) {
      continue;
    }
    auto& vec = output.data[column->second];
    if (WriteField(vec, row, value, ReadField(value, bind.index, column->first),
                   bind.index, column->first)) {
      duckdb::FlatVector::ValidityMutable(vec).SetValid(row);
    }
  }
  // Trailing content would make the stored _source invalid JSON (and corrupt
  // the GET _doc envelope it gets embedded into verbatim).
  if (!doc.at_end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] has trailing content"));
  }
}

void EsRowWriter::Write(const EsWriteBindData& bind, std::string_view id,
                        std::string_view source, const char* limit,
                        const std::shared_ptr<const std::string>& storage,
                        duckdb::DataChunk& output, duckdb::idx_t row) {
  if (json.Parse(source, limit - source.data()) != simdjson::SUCCESS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("failed to parse document for index [", bind.index, "]"));
  }
  WriteEsDocRow(bind, fields, json.Document(), id, source, output, row,
                storage);
}

void FailEsDocRow(const EsWriteBindData& bind, EsWriteItem& item,
                  const irs::SqlException& error, duckdb::DataChunk& output,
                  duckdb::idx_t row) {
  for (const auto& [name, column] : bind.field_columns) {
    duckdb::FlatVector::ValidityMutable(output.data[column]).SetInvalid(row);
  }
  item.error = std::make_shared<duckdb::ErrorData>(error);
}

void RegisterEsDoc(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;

  loader.AddFunction(duckdb::TableFunction{"es_doc",
                                           {kVarchar, kVarchar, kVarchar},
                                           EsDocExecute,
                                           EsDocBind,
                                           EsOnceState::Init});
}

}  // namespace sdb::connector
