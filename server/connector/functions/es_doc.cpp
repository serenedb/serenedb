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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <cmath>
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
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "connector/common.hpp"
#include "connector/functions/es_common.hpp"
#include "pg/connection_context.hpp"

namespace sdb::connector {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowFieldParseError(
  std::string_view index, std::string_view field, std::string_view expected) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse field [", field, "] for index [",
                          index, "]: expected ", expected));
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

bool IsPlainInteger(std::string_view digits) {
  return !digits.empty() && digits.front() != '0' &&
         absl::c_all_of(digits, absl::ascii_isdigit);
}

std::string_view NumberText(simdjson::ondemand::value value,
                            std::string_view index, std::string_view field,
                            std::string_view expected) {
  const auto text = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  if (!IsPlainInteger(text) && !IsJson(value)) {
    ThrowFieldParseError(index, field, expected);
  }
  return text;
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
        IsPlainInteger(digits)))) {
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

// Elasticsearch reads a JSON number of four digits as a year.
constexpr int64_t kFirstDateYear = 1000;
constexpr int64_t kLastDateYear = 9999;

// `custom` is the format of a date field, null = the default one.
IRS_FORCE_INLINE bool WriteField(duckdb::Vector& vec, duckdb::idx_t row,
                                 simdjson::ondemand::value value,
                                 const EsFieldValue& read,
                                 std::string_view index, std::string_view field,
                                 const EsDateFormat* custom = nullptr) {
  using JsonType = simdjson::ondemand::json_type;
  const auto id = vec.GetType().id();

  // ES treats an empty string as null for numbers alone.
  if (id != duckdb::LogicalTypeId::VARCHAR &&
      id != duckdb::LogicalTypeId::BOOLEAN &&
      id != duckdb::LogicalTypeId::TIMESTAMP && read.type == JsonType::string &&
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
      duckdb::timestamp_t ts;
      if (int64_t ms = 0; read.type == JsonType::number && !custom &&
                          value.get_int64().get(ms) == simdjson::SUCCESS &&
                          (ms < kFirstDateYear || ms > kLastDateYear))
        [[likely]] {
        if (!duckdb::Timestamp::TryFromEpochUnits(
              ms, duckdb::Interval::MICROS_PER_MSEC, ts.value)) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
      } else {
        constexpr std::string_view kDate = "a date in its [format]";
        const auto text = read.type == JsonType::string ? read.text
                          : read.type == JsonType::number
                            ? NumberText(value, index, field, kDate)
                            : std::string_view{};
        if (!(custom ? custom->Read(text, ts) : ReadEsDate(text, ts))) {
          ThrowFieldParseError(index, field, kDate);
        }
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

[[noreturn]] IRS_NO_INLINE void RefuseStrict(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_DEFINITION),
                  ERR_MSG("mapping set to strict, dynamic introduction of [",
                          field, "] within [_doc] is not allowed"));
}

IRS_NO_INLINE void MeetUnmappedField(const EsWriteBindData& bind,
                                     std::string_view field,
                                     simdjson::ondemand::value value) {
  if (bind.dynamic == EsDynamic::Strict) {
    RefuseStrict(EsTopName(field));
  }
  if (HasEsValue(value)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("field [", field, "] of index [", bind.index, "] is not mapped"));
  }
}

bool IsNumber(const duckdb::LogicalType& type) {
  return type.id() != duckdb::LogicalTypeId::VARCHAR &&
         type.id() != duckdb::LogicalTypeId::BOOLEAN &&
         type.id() != duckdb::LogicalTypeId::TIMESTAMP;
}

// Without `coerce`, a number has to be one.
void RequireUncoerced(const duckdb::LogicalType& type,
                      simdjson::ondemand::value value, const EsFieldValue& read,
                      std::string_view index, std::string_view field) {
  if (!IsNumber(type)) {
    return;
  }
  const bool whole = type.id() == duckdb::LogicalTypeId::BIGINT ||
                     type.id() == duckdb::LogicalTypeId::INTEGER;
  double number = 0;
  if (read.type == simdjson::ondemand::json_type::string ||
      (whole && read.type == simdjson::ondemand::json_type::number &&
       value.get_double().get(number) == simdjson::SUCCESS &&
       number != std::trunc(number))) {
    ThrowFieldParseError(index, field,
                         whole ? "an integer, since [coerce] is false"
                               : "a number, since [coerce] is false");
  }
}

// Whether `ignore_malformed` covers the value: it is JSON, and a kind of value
// that Elasticsearch skips.
bool IsMalformedValue(const duckdb::LogicalType& type,
                      simdjson::ondemand::value value, const EsFieldValue& read,
                      std::string_view index, std::string_view field) {
  using JsonType = simdjson::ondemand::json_type;
  switch (read.type) {
    case JsonType::string:
      return true;
    case JsonType::boolean:
    case JsonType::number:
      ScalarText(value, read.type, index, field);
      return true;
    case JsonType::object:
      return type.id() == duckdb::LogicalTypeId::TIMESTAMP && IsJson(value);
    default:
      return false;
  }
}

void SetWritten(const EsFieldColumns::value_type& field, duckdb::Vector& vec,
                duckdb::idx_t row) {
  auto& validity = duckdb::FlatVector::ValidityMutable(vec);
  if (validity.RowIsValid(row)) [[unlikely]] {
    if (field.second.options && field.second.options->copied_to) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("failed to parse: field [", field.first,
                "] gets several values, which is not supported yet: a document "
                "can have one value for the target of a [copy_to]"));
    }
    ThrowDuplicateField(field.first);
  }
  validity.SetValid(row);
}

void WriteNull(const EsFieldColumns::value_type& field,
               duckdb::DataChunk& output, duckdb::idx_t row) {
  const auto& options = *field.second.options;
  auto& vec = output.data[field.second.column];
  if (options.null_value) {
    SetWritten(field, vec, row);
    vec.SetValue(row, *options.null_value);
  } else if (!options.copied_to &&
             duckdb::FlatVector::Validity(vec).RowIsValid(row)) {
    ThrowDuplicateField(field.first);
  }
}

IRS_NO_INLINE void WriteNullWithOptions(const EsFieldColumns::value_type& field,
                                        duckdb::DataChunk& output,
                                        duckdb::idx_t row) {
  for (const auto* target : field.second.options->targets) {
    WriteNull(*target, output, row);
  }
  WriteNull(field, output, row);
}

IRS_NO_INLINE void WriteWithOptions(const EsWriteBindData& bind,
                                    const EsFieldColumns::value_type& field,
                                    simdjson::ondemand::value value,
                                    const EsFieldValue& read,
                                    std::vector<std::string_view>& ignored,
                                    duckdb::DataChunk& output,
                                    duckdb::idx_t row) {
  const auto write = [&](const EsFieldColumns::value_type& to) {
    auto& vec = output.data[to.second.column];
    switch (WriteEsField(vec, row, value, read, bind.index, to.first,
                         to.second.options)) {
      case EsWritten::Value:
        SetWritten(to, vec, row);
        break;
      case EsWritten::Ignored:
        ignored.push_back(to.first);
        [[fallthrough]];
      case EsWritten::Null:
        if (!to.second.options || !to.second.options->copied_to) {
          duckdb::FlatVector::ValidityMutable(vec).SetInvalid(row);
        }
        break;
    }
  };
  const auto& options = *field.second.options;
  for (const auto& target : options.unmapped_targets) {
    MeetUnmappedField(bind, target, value);
  }
  for (const auto* target : options.targets) {
    write(*target);
  }
  write(field);
}

}  // namespace

void ThrowMalformedDocument(std::string_view index) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("malformed document for index [", index, "]"));
}

void ThrowDuplicateField(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse: Duplicate field '", field, "'"));
}

EsFieldValue ReadEsField(simdjson::ondemand::value& value,
                         std::string_view index, std::string_view field) {
  return ReadField(value, index, field);
}

EsWritten WriteEsField(duckdb::Vector& vec, duckdb::idx_t row,
                       simdjson::ondemand::value value,
                       const EsFieldValue& read, std::string_view index,
                       std::string_view field, const EsFieldOptions* options) {
  if (!options) {
    return WriteField(vec, row, value, read, index, field) ? EsWritten::Value
                                                           : EsWritten::Null;
  }
  try {
    if (!options->coerce) {
      RequireUncoerced(vec.GetType(), value, read, index, field);
    }
    if (WriteField(vec, row, value, read, index, field,
                   options->format ? &*options->format : nullptr)) {
      return EsWritten::Value;
    }
  } catch (const irs::SqlException&) {
    if (options->ignore_malformed &&
        IsMalformedValue(vec.GetType(), value, read, index, field)) {
      return EsWritten::Ignored;
    }
    throw;
  }
  if (!options->null_value) {
    return EsWritten::Null;
  }
  vec.SetValue(row, *options->null_value);
  return EsWritten::Value;
}

std::optional<EsFieldOptions> EsFieldOptions::Read(
  const duckdb::LogicalType& type, const catalog::Tags* settings,
  absl::FunctionRef<std::string_view(std::string_view)> parameter) {
  const auto is = [&](std::string_view name, std::string_view tag,
                      std::string_view value) {
    const auto given = parameter(name);
    return given.empty() ? settings && settings->contains(std::string{tag})
                         : given == value;
  };
  EsFieldOptions options;
  if (type.id() == duckdb::LogicalTypeId::TIMESTAMP) {
    if (const auto format = parameter("format"); !format.empty()) {
      options.format.emplace(format);
    }
  }
  options.coerce = !IsNumber(type) || !is("coerce", kEsCoerceTag, "false");
  options.ignore_malformed =
    type.id() != duckdb::LogicalTypeId::VARCHAR &&
    is("ignore_malformed", kEsIgnoreMalformedTag, "true");
  options.copy_to = EsCopyTargets(parameter("copy_to"));
  if (const auto json = parameter("null_value"); !json.empty()) {
    utils::JsonParser parser;
    duckdb::Vector vec{type, 1};
    if (const auto ec = parser.Parse(absl::StrCat("[", json, "]"));
        ec != simdjson::SUCCESS) {
      RefuseEsMapping(simdjson::error_message(ec));
    }
    simdjson::ondemand::value value = parser.Document().get_array().at(0);
    const auto read = ReadField(value, "", "null_value");
    WriteEsField(vec, 0, value, read, "", "null_value", &options);
    options.null_value = vec.GetValue(0);
  }
  if (!options.format && !options.null_value && options.coerce &&
      !options.ignore_malformed && options.copy_to.empty()) {
    return std::nullopt;
  }
  return options;
}

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> binder,
  std::string index, std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = std::make_unique<EsWriteBindData>();
  data->index = std::move(index);

  const auto table =
    GetEsTable(binder ? binder->GetLookup() : catalog::SessionLookup(context),
               data->index, catalog::AclMode::NoRights);
  const auto& definition = table.object->As<catalog::TableDefinition>();
  const auto& columns = definition.columns;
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
    if (name == kEsIgnoredColumn && type.id() == duckdb::LogicalTypeId::LIST) {
      data->ignored_column = i;
    } else if (text && name == kEsIdColumn) {
      id = i;
    } else if (text && name == kEsSourceColumn) {
      source = i;
    } else {
      auto options = EsFieldOptions::Read(
        type, &definition.tags, [&](std::string_view parameter) {
          return columns[i].tags.empty()
                   ? std::string_view{}
                   : EsTag(columns[i],
                           absl::StrCat(kEsParameterTag, parameter));
        });
      data->field_columns.emplace(
        name, EsFieldTarget{i, options ? &data->field_options.emplace_back(
                                           *std::move(options))
                                       : nullptr});
    }
  }
  if (!id || !source) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("table [", data->index,
                            "] cannot store documents: it needs text columns [",
                            kEsIdColumn, "] and [", kEsSourceColumn, "]"));
  }
  data->dynamic = EsDynamicOf(definition);
  data->disabled_fields = EsDisabledFields(definition);
  data->id_column = *id;
  data->source_column = *source;
  // Adds to the options, whose addresses stay.
  for (size_t n = data->field_options.size(), at = 0; at != n; ++at) {
    auto& options = data->field_options[at];
    for (const auto& name : options.copy_to) {
      const auto target = data->field_columns.find(name);
      if (target != data->field_columns.end()) {
        auto& to = target->second;
        if (!to.options) {
          to.options = &data->field_options.emplace_back();
        }
        to.options->copied_to = true;
        options.targets.push_back(&*target);
      } else if (data->dynamic != EsDynamic::False) {
        options.unmapped_targets.push_back(name);
      }
    }
  }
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
    data->group =
      &irs::utils::downCast<EsGroupedSource>(*input.ref.bind_info).input;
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
    const auto clear = [&](size_t column) {
      duckdb::FlatVector::ValidityMutable(output.data[column])
        .SetAllInvalid(count);
    };
    for (const auto& [name, field] : bind.field_columns) {
      clear(field.column);
    }
    if (bind.ignored_column) {
      clear(*bind.ignored_column);
    }
  }

  simdjson::ondemand::object object;
  if (doc.get_object().get(object) != simdjson::SUCCESS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] must be a JSON object"));
  }
  std::vector<std::string_view> ignored;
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
        simdjson::ondemand::value unmapped;
        if (field.value().get(unmapped) != simdjson::SUCCESS ||
            !IsJson(unmapped)) {
          ThrowMalformedDocument(bind.index);
        }
        if (bind.dynamic != EsDynamic::False &&
            !bind.disabled_fields.contains(EsTopName(key))) {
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
    auto& vec = output.data[column->second.column];
    const auto* options = column->second.options;
    if (IsJsonNull(value)) {
      if (options) [[unlikely]] {
        WriteNullWithOptions(*column, output, row);
      } else if (duckdb::FlatVector::Validity(vec).RowIsValid(row))
        [[unlikely]] {
        ThrowDuplicateField(column->first);
      }
      continue;
    }
    const auto read = ReadField(value, bind.index, column->first);
    if (options) [[unlikely]] {
      WriteWithOptions(bind, *column, value, read, ignored, output, row);
    } else if (WriteField(vec, row, value, read, bind.index, column->first)) {
      SetWritten(*column, vec, row);
    } else {
      duckdb::FlatVector::ValidityMutable(vec).SetInvalid(row);
    }
  }
  if (!ignored.empty() && bind.ignored_column) [[unlikely]] {
    absl::c_sort(ignored);
    std::vector<duckdb::Value> names;
    for (const auto name : ignored) {
      names.emplace_back(std::string{name});
    }
    output.data[*bind.ignored_column].SetValue(
      row, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(names)));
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
  for (const auto& [name, field] : bind.field_columns) {
    duckdb::FlatVector::ValidityMutable(output.data[field.column])
      .SetInvalid(row);
  }
  if (bind.ignored_column) {
    duckdb::FlatVector::ValidityMutable(output.data[*bind.ignored_column])
      .SetInvalid(row);
  }
  item.error = std::make_shared<duckdb::ErrorData>(error);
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
