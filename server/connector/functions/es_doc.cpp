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

#include "connector/functions/es_doc.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>
#include <simdutf.h>

#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/vector_buffer.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "connector/common.hpp"
#include "connector/functions/es_common.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowFieldParseError(
  std::string_view index, std::string_view field, std::string_view expected) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse field [", field, "] for index [",
                          index, "]: expected ", expected));
}

// A document field, read exactly once. An ondemand value cannot be re-read:
// every get_string() unescapes into the parser's string buffer again, so
// asking twice walks it off the end.
struct FieldValue {
  simdjson::ondemand::json_type type{};
  // Set when type is string; the only unescape of this value.
  std::string_view text;
};

FieldValue ReadFieldValue(simdjson::ondemand::value& value,
                          std::string_view index, std::string_view field) {
  FieldValue out;
  if (value.type().get(out.type) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a JSON value");
  }
  if (out.type == simdjson::ondemand::json_type::string &&
      value.get_string().get(out.text) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a string");
  }
  return out;
}

template<typename T>
[[gnu::noinline]] bool ParseLooseText(std::string_view text, T& out) {
  text = absl::StripAsciiWhitespace(text);
  const char* const end = text.data() + text.size();
  const fast_float::parse_options options{
    fast_float::chars_format::general |
    fast_float::chars_format::allow_leading_plus |
    fast_float::chars_format::no_infnan};
  const auto [ptr, ec] =
    fast_float::from_chars_advanced(text.data(), end, out, options);
  return ec == std::errc{} && ptr == end;
}

template<typename T>
bool ParseText(std::string_view text, T& out) {
  return duckdb::TextParse::Number<duckdb::TextForm::DuckDBStrict>(
           text.data(), text.size(), text.data() + text.size(), '.', out)
           .Ok() ||
         ParseLooseText(text, out);
}

// ES default coercion: numeric fields accept JSON strings ("42") and
// truncate floating points; real corpora (e.g. rally's pmc) depend on it.
int64_t CoerceInt64(simdjson::ondemand::value& value, const FieldValue& read,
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

double CoerceDouble(simdjson::ondemand::value& value, const FieldValue& read,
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

// false = the value reduces to NULL (ES treats an empty string as null for
// every non-string field type).
bool WriteDocField(duckdb::Vector& vec, duckdb::idx_t row,
                   simdjson::ondemand::value value, std::string_view index,
                   std::string_view field) {
  using JsonType = simdjson::ondemand::json_type;
  const auto read = ReadFieldValue(value, index, field);
  const auto id = vec.GetType().id();

  // ES treats an empty string as null for every non-string field type.
  if (id != duckdb::LogicalTypeId::VARCHAR && read.type == JsonType::string &&
      read.text.empty()) {
    return false;
  }

  switch (id) {
    case duckdb::LogicalTypeId::VARCHAR: {
      if (read.type != JsonType::string) {
        ThrowFieldParseError(index, field, "a string");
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
      duckdb::FlatVector::GetDataMutable<float>(vec)[row] =
        static_cast<float>(CoerceDouble(value, read, index, field));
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
          (read.text == "true" || read.text == "false")) {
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
        if (value.get_int64().get(ms) != simdjson::SUCCESS ||
            !duckdb::Timestamp::TryFromEpochUnits(
              ms, duckdb::Interval::MICROS_PER_MSEC, ts.value)) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
      } else {
        if (read.type != JsonType::string || !ParseEsDate(read.text, ts)) {
          ThrowFieldParseError(index, field,
                               "an ISO-8601 date or epoch milliseconds");
        }
      }
      duckdb::FlatVector::GetDataMutable<duckdb::timestamp_t>(vec)[row] = ts;
      return true;
    }
    default:
      ThrowFieldParseError(index, field, "a supported type");
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowUnmappedField(EsDynamic dynamic,
                                                   std::string_view field) {
  if (dynamic == EsDynamic::Strict) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_DEFINITION),
                    ERR_MSG("mapping set to strict, dynamic introduction of [",
                            field, "] within [_doc] is not allowed"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("unmapped field [", field, "]"));
}

void SkipUnmappedField(auto& field, EsDynamic dynamic, std::string_view index,
                       std::string_view key) {
  simdjson::ondemand::value value;
  if (field.value().get(value) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, key, "a JSON value");
  }
  if (dynamic == EsDynamic::Strict || !IsJsonNull(value)) {
    ThrowUnmappedField(dynamic, key);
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
  const auto& body = data->sql_body.emplace(input.inputs[2]);
  if (duckdb::StringValue::Get(body).empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("request body is required"));
  }
  return data;
}

struct EsDocState final : duckdb::GlobalTableFunctionState {
  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
    return std::make_unique<EsDocState>();
  }

  bool done = false;
};

void EsDocExecute(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<EsDocState>(*input.global_state);
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = irs::utils::downCast<EsWriteBindData>(*input.bind_data);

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

}  // namespace

bool ParseEsDate(std::string_view text, duckdb::timestamp_t& ts) {
  bool has_offset = false;
  duckdb::string_t tz{nullptr, 0};
  return duckdb::Timestamp::TryConvertTimestampTZ(
           text.data(), text.size(), ts, /*use_offset=*/true, has_offset, tz) ==
           duckdb::TimestampCastResult::SUCCESS &&
         tz.GetSize() == 0;
}

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> binder,
  std::string index, std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names, bool maps_fields) {
  auto data = std::make_unique<EsWriteBindData>();
  data->index = std::move(index);

  const auto table =
    GetEsTable(binder ? binder->GetLookup() : catalog::SessionLookup(context),
               data->index, catalog::AclMode::NoRights);
  const auto& definition = table.object->As<catalog::TableDefinition>();
  const auto& columns = definition.columns;
  if (maps_fields) {
    data->dynamic = EsDynamicOf(definition);
  }
  irs::containers::ReserveMore(return_types, columns.size());
  irs::containers::ReserveMore(names, columns.size());
  std::optional<size_t> id;
  std::optional<size_t> source;
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto& name = columns[i].name;
    const auto& type = columns[i].type;
    const bool text = type.id() == duckdb::LogicalTypeId::VARCHAR;
    return_types.push_back(type);
    names.emplace_back(name);
    if (text && name == kEsIdColumn) {
      id = i;
    } else if (text && name == kEsSourceColumn) {
      source = i;
    } else if (auto field = std::string_view{name};
               text && absl::ConsumeSuffix(&field, kEsKeywordSuffix) &&
               data->field_columns.contains(field)) {
      data->field_columns.find(field)->second.keyword = i;
    } else {
      data->field_columns.emplace(name, EsFieldColumn{.column = i});
    }
  }
  if (!id || !source) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("table [", data->index,
                            "] cannot store documents: it needs text columns [",
                            kEsIdColumn, "] and [", kEsSourceColumn, "]"));
  }
  data->id_column = *id;
  data->source_column = *source;
  return data;
}

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names, bool maps_fields) {
  const auto& index_arg = input.inputs[0];
  if (index_arg.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("index name cannot be NULL"));
  }
  return BindEsWriteTarget(context, input.binder,
                           index_arg.GetValue<std::string>(), return_types,
                           names, maps_fields);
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
    for (const auto& [name, field] : bind.field_columns) {
      duckdb::FlatVector::ValidityMutable(output.data[field.column])
        .SetAllInvalid(count);
      if (field.keyword) {
        duckdb::FlatVector::ValidityMutable(output.data[*field.keyword])
          .SetAllInvalid(count);
      }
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("malformed document for index [", bind.index, "]"));
      }
      const auto it = bind.field_columns.find(key);
      if (it == bind.field_columns.end()) {
        if (bind.dynamic != EsDynamic::False) {
          SkipUnmappedField(field, bind.dynamic, bind.index, key);
        }
        continue;  // unmapped field: lives only in _source
      }
      column = &*it;
      cached =
        key.find_first_of("\\\"") == std::string_view::npos ? column : nullptr;
    }
    simdjson::ondemand::value value;
    if (field.value().get(value) != simdjson::SUCCESS) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("malformed document for index [", bind.index, "]"));
    }
    const auto& target = column->second;
    auto& vec = output.data[target.column];
    const bool valid =
      !IsJsonNull(value) &&
      WriteDocField(vec, row, value, bind.index, column->first);
    duckdb::FlatVector::ValidityMutable(vec).Set(row, valid);
    if (target.keyword) {
      constexpr size_t kIgnoreAbove = 256;
      auto& keyword = output.data[*target.keyword];
      const auto text =
        valid ? duckdb::FlatVector::GetData<duckdb::string_t>(vec)[row].AsView()
              : std::string_view{};
      const bool kept = valid && (text.size() <= kIgnoreAbove ||
                                  simdutf::count_utf8(
                                    text.data(), text.size()) <= kIgnoreAbove);
      if (kept) {
        SetString(keyword, row, text);
      }
      duckdb::FlatVector::ValidityMutable(keyword).Set(row, kept);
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

void RegisterEsDoc(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;

  loader.AddFunction(duckdb::TableFunction{"es_doc",
                                           {kVarchar, kVarchar, kVarchar},
                                           EsDocExecute,
                                           EsDocBind,
                                           EsDocState::Init});
}

}  // namespace sdb::connector
