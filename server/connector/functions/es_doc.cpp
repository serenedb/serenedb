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
#include <absl/strings/strip.h>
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
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>
#include <utility>

#include "connector/common.h"
#include "connector/functions/es_common.h"
#include "connector/functions/es_geo.h"
#include "connector/functions/es_ip.h"
#include "connector/functions/es_number.h"
#include "connector/functions/es_vector.h"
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

// Without the coercion of the other numbers.
uint64_t ReadUnsigned(simdjson::ondemand::value& value,
                      const EsFieldValue& read, std::string_view index,
                      std::string_view field) {
  constexpr std::string_view kExpected = "an unsigned 64-bit integer";
  const bool number = read.type == simdjson::ondemand::json_type::number;
  if (!number && read.type != simdjson::ondemand::json_type::string) {
    ThrowFieldParseError(index, field, kExpected);
  }
  const auto text =
    number ? absl::StripTrailingAsciiWhitespace(value.raw_json_token())
           : read.text;
  if (uint64_t v = 0; ParseText(text, v)) {
    return v;
  }
  const auto decimal = ReadEsDecimal(text);
  if (!decimal || decimal->Floor() < 0 || decimal->Floor() != decimal->Ceil()) {
    ThrowFieldParseError(index, field, kExpected);
  }
  auto whole = decimal->Floor();
  if (number && text.find_first_of(".eE") != std::string_view::npos) {
    whole = std::min<absl::int128>(whole, std::numeric_limits<int64_t>::max());
  }
  if (whole > std::numeric_limits<uint64_t>::max()) {
    ThrowFieldParseError(index, field, kExpected);
  }
  return static_cast<uint64_t>(whole);
}

template<typename T>
bool WriteWhole(duckdb::Vector& vec, duckdb::idx_t row, int64_t value) {
  duckdb::FlatVector::GetDataMutable<T>(vec)[row] = static_cast<T>(value);
  return std::in_range<T>(value);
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

IRS_NO_INLINE void CheckConstant(const EsFieldRule& rule,
                                 std::string_view value, std::string_view index,
                                 std::string_view field) {
  if (rule.constant.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("field [", field, "] of index [", index, "] has no value yet"));
  }
  if (value != rule.constant) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("[constant_keyword] field [", field,
              "] only accepts values that are equal to the value defined in "
              "the mappings, but got [",
              value, "]"));
  }
}

IRS_NO_INLINE EsPoint ReadPoint(simdjson::ondemand::value value,
                                const EsFieldValue& read,
                                std::string_view index,
                                std::string_view field) {
  const auto point = ReadEsPoint(value, read.type, read.text, true);
  if (!point) {
    ThrowFieldParseError(index, field,
                         absl::StrCat("a geo_point, but ", point.error()));
  }
  if (!IsEsLatitude(point->lat)) {
    ThrowFieldParseError(index, field,
                         absl::StrCat("a geo_point, but illegal latitude value "
                                      "[",
                                      EsDoubleText(point->lat), "]"));
  }
  if (!IsEsLongitude(point->lon)) {
    ThrowFieldParseError(index, field,
                         absl::StrCat("a geo_point, but illegal longitude "
                                      "value [",
                                      EsDoubleText(point->lon), "]"));
  }
  return RoundEsPoint(*point);
}

// The text of the value.
IRS_NO_INLINE std::string_view WriteVector(
  duckdb::Vector& vec, duckdb::idx_t row, simdjson::ondemand::value value,
  std::string_view index, std::string_view field, const EsFieldRule& rule) {
  std::string_view json;
  if (value.type() == simdjson::ondemand::json_type::array) {
    if (value.raw_json().get(json) != simdjson::SUCCESS) {
      ThrowMalformedDocument(index);
    }
  } else {
    json = value.raw_json_token();
  }
  json = absl::StripTrailingAsciiWhitespace(json);
  if (const auto problem = WriteEsVector(vec, row, json, rule.similarity);
      !problem.empty()) {
    ThrowFieldParseError(index, field,
                         absl::StrCat("a dense_vector, but ", problem));
  }
  return json;
}

// Elasticsearch reads a JSON number of four digits as a year.
constexpr int64_t kFirstDateYear = 1000;
constexpr int64_t kLastDateYear = 9999;

IRS_FORCE_INLINE bool WriteField(duckdb::Vector& vec, duckdb::idx_t row,
                                 simdjson::ondemand::value value,
                                 const EsFieldValue& read,
                                 std::string_view index, std::string_view field,
                                 const EsFieldRule* rule) {
  using JsonType = simdjson::ondemand::json_type;
  const auto id = vec.GetType().id();

  // ES treats an empty string as null for numbers alone.
  if (read.type == JsonType::string && read.text.empty() &&
      id != duckdb::LogicalTypeId::VARCHAR &&
      id != duckdb::LogicalTypeId::BOOLEAN &&
      id != duckdb::LogicalTypeId::TIMESTAMP &&
      id != duckdb::LogicalTypeId::TIMESTAMP_NS &&
      id != duckdb::LogicalTypeId::STRUCT) {
    return false;
  }

  switch (id) {
    case duckdb::LogicalTypeId::VARCHAR: {
      if (rule && rule->kind == EsFieldRule::Kind::Binary &&
          read.type != JsonType::string) {
        ThrowFieldParseError(index, field, "a Base64 string");
      }
      const auto text = read.type == JsonType::string
                          ? read.text
                          : ScalarText(value, read.type, index, field);
      if (rule && rule->kind == EsFieldRule::Kind::Constant) [[unlikely]] {
        CheckConstant(*rule, text, index, field);
      }
      SetString(vec, row, text);
      return true;
    }
    case duckdb::LogicalTypeId::BIGINT: {
      duckdb::FlatVector::GetDataMutable<int64_t>(vec)[row] =
        CoerceInt64(value, read, index, field, "a 64-bit integer");
      return true;
    }
    case duckdb::LogicalTypeId::INTEGER: {
      constexpr std::string_view kExpected = "a 32-bit integer";
      if (!WriteWhole<int32_t>(
            vec, row, CoerceInt64(value, read, index, field, kExpected))) {
        ThrowFieldParseError(index, field, kExpected);
      }
      return true;
    }
    case duckdb::LogicalTypeId::SMALLINT: {
      constexpr std::string_view kExpected = "a 16-bit integer";
      if (!WriteWhole<int16_t>(
            vec, row, CoerceInt64(value, read, index, field, kExpected))) {
        ThrowFieldParseError(index, field, kExpected);
      }
      return true;
    }
    case duckdb::LogicalTypeId::TINYINT: {
      constexpr std::string_view kExpected = "an 8-bit integer";
      if (!WriteWhole<int8_t>(
            vec, row, CoerceInt64(value, read, index, field, kExpected))) {
        ThrowFieldParseError(index, field, kExpected);
      }
      return true;
    }
    case duckdb::LogicalTypeId::UBIGINT: {
      duckdb::FlatVector::GetDataMutable<uint64_t>(vec)[row] =
        ReadUnsigned(value, read, index, field);
      return true;
    }
    case duckdb::LogicalTypeId::DOUBLE: {
      auto v = CoerceDouble(value, read, index, field);
      if (rule) [[unlikely]] {
        if (!(std::abs(v * rule->factor) < 0x1p63)) {
          ThrowFieldParseError(index, field,
                               "a number that fits its [scaling_factor]");
        }
        v = static_cast<double>(ScaleEsNumber(v, rule->factor)) / rule->factor;
      }
      duckdb::FlatVector::GetDataMutable<double>(vec)[row] = v;
      return true;
    }
    case duckdb::LogicalTypeId::FLOAT: {
      const auto d = CoerceDouble(value, read, index, field);
      const auto v = rule ? ToEsHalfFloat(d) : static_cast<float>(d);
      if (!std::isfinite(v)) [[unlikely]] {
        ThrowFieldParseError(
          index, field,
          rule ? "a finite 16-bit float" : "a finite 32-bit float");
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
      const EsDateFormat* const custom = rule ? &*rule->format : nullptr;
      if (int64_t ms = 0; read.type == JsonType::number && !custom &&
                          value.get_int64().get(ms) == simdjson::SUCCESS &&
                          (ms < kFirstDateYear || ms > kLastDateYear))
        [[likely]] {
        if (!duckdb::Timestamp::TryFromEpochUnits(
              ms, duckdb::Interval::MICROS_PER_MSEC, ts.value)) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
      } else {
        const auto text =
          read.type == JsonType::string ? read.text
          : read.type == JsonType::number
            ? absl::StripTrailingAsciiWhitespace(value.raw_json_token())
            : std::string_view{};
        if (!(custom ? custom->Read(text, ts) : ReadEsDate(text, ts))) {
          ThrowFieldParseError(index, field, "a date in its [format]");
        }
      }
      duckdb::FlatVector::GetDataMutable<duckdb::timestamp_t>(vec)[row] = ts;
      return true;
    }
    case duckdb::LogicalTypeId::TIMESTAMP_NS: {
      const auto text =
        read.type == JsonType::string ? read.text
        : read.type == JsonType::number
          ? absl::StripTrailingAsciiWhitespace(value.raw_json_token())
          : std::string_view{};
      const auto date = rule->format->ReadNanos(text);
      if (!date) {
        ThrowFieldParseError(index, field, "a date in its [format]");
      }
      if (const auto problem = EsNanosProblem(date->first); !problem.empty()) {
        ThrowFieldParseError(
          index, field,
          absl::StrCat("a date_nanos, but date[", text, "] ", problem));
      }
      duckdb::FlatVector::GetDataMutable<int64_t>(vec)[row] =
        static_cast<int64_t>(date->first);
      return true;
    }
    case duckdb::LogicalTypeId::STRUCT: {
      if (rule) {
        SetEsPoint(vec, row, ReadPoint(value, read, index, field));
        return true;
      }
      const auto address =
        read.type == JsonType::string ? ReadEsIp(read.text) : std::nullopt;
      if (!address) {
        ThrowFieldParseError(index, field, "an IP string literal");
      }
      SetEsIp(vec, row, *address);
      return true;
    }
    case duckdb::LogicalTypeId::ARRAY:
      if (rule) {
        WriteVector(vec, row, value, index, field, *rule);
        return true;
      }
      [[fallthrough]];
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

// The index reads the parts of a point, whose nulls are their own.
bool IsPoint(const EsFieldColumn& field) {
  return field.rule && field.rule->kind == EsFieldRule::Kind::GeoPoint;
}

bool IsVector(const EsFieldColumn& field) {
  return field.rule && field.rule->kind == EsFieldRule::Kind::Vector;
}

IRS_NO_INLINE void MeetUnmappedField(const EsWriteBindData& bind,
                                     std::string_view field,
                                     simdjson::ondemand::value value) {
  if (bind.dynamic == EsDynamic::Strict) {
    RefuseEsStrict(EsTopName(field));
  }
  if (HasEsValue(value)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("field [", field, "] of index [", bind.index, "] is not mapped"));
  }
}

}  // namespace

void ThrowDuplicateField(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse: Duplicate field '", field, "'"));
}

void RefuseEsStrict(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_DEFINITION),
                  ERR_MSG("mapping set to strict, dynamic introduction of [",
                          field, "] within [_doc] is not allowed"));
}

EsFieldValue ReadEsField(simdjson::ondemand::value& value,
                         std::string_view index, std::string_view field) {
  return ReadField(value, index, field);
}

bool WriteEsField(duckdb::Vector& vec, duckdb::idx_t row,
                  simdjson::ondemand::value value, const EsFieldValue& read,
                  std::string_view index, std::string_view field,
                  const EsFieldRule* rule) {
  return WriteField(vec, row, value, read, index, field, rule);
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
      auto rule = EsFieldRuleOf(EsColumnType(column), [&](auto parameter) {
        return EsTag(column, absl::StrCat(kEsParameterTag, parameter));
      });
      data->has_vectors |= rule && rule->kind == EsFieldRule::Kind::Vector;
      data->field_columns.emplace(
        name,
        EsFieldColumn{
          i, rule ? &data->rules.emplace_back(*std::move(rule)) : nullptr});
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
  data->disabled_fields = EsDisabledFields(*table);
  data->aliases = EsFieldAliases(*table);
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
    for (const auto& [name, field] : bind.field_columns) {
      auto& vec = output.data[field.column];
      duckdb::FlatVector::ValidityMutable(vec).SetAllInvalid(count);
      if (IsPoint(field)) {
        for (auto& part : duckdb::StructVector::GetEntries(vec)) {
          duckdb::FlatVector::ValidityMutable(part).SetAllInvalid(count);
        }
      }
    }
  }

  const char* start = nullptr;
  if (bind.has_vectors) {
    start = std::string_view{doc.raw_json_token()}.data();
  }
  std::vector<std::string_view> vectors;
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
    if (field.key().get(raw) != simdjson::SUCCESS || !column ||
        !raw.unsafe_is_equal(column->first)) {
      std::string_view key;
      if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
        ThrowMalformedDocument(bind.index);
      }
      const auto it = bind.field_columns.find(key);
      if (it == bind.field_columns.end()) {
        if (!bind.aliases.empty() && bind.aliases.contains(EsTopName(key)))
          [[unlikely]] {
          ThrowEsAliasWrite(EsTopName(key));
        }
        if (bind.dynamic != EsDynamic::False &&
            !bind.disabled_fields.contains(EsTopName(key))) {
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
    auto& vec = output.data[column->second.column];
    if (bind.has_vectors && IsVector(column->second)) [[unlikely]] {
      // Found in the stored text, which can be another copy.
      const auto offset = source.find('{');
      const auto* const key = raw.raw() - 1;
      const bool null = IsJsonNull(value);
      if (duckdb::FlatVector::Validity(vec).RowIsValid(row)) {
        ThrowDuplicateField(column->first);
      }
      const auto json = null ? absl::StripTrailingAsciiWhitespace(
                                 std::string_view{value.raw_json_token()})
                             : WriteVector(vec, row, value, bind.index,
                                           column->first, *column->second.rule);
      if (!null) {
        duckdb::FlatVector::ValidityMutable(vec).SetValid(row);
      }
      vectors.push_back(
        source.substr(offset + (key - start), json.data() + json.size() - key));
      continue;
    }
    if (IsJsonNull(value)) {
      if (duckdb::FlatVector::Validity(vec).RowIsValid(row)) [[unlikely]] {
        ThrowDuplicateField(column->first);
      }
      if (column->second.rule &&
          column->second.rule->kind == EsFieldRule::Kind::Constant) {
        ThrowFieldParseError(bind.index, column->first, "a value");
      }
      continue;
    }
    if (WriteField(vec, row, value, ReadField(value, bind.index, column->first),
                   bind.index, column->first, column->second.rule)) {
      auto& validity = duckdb::FlatVector::ValidityMutable(vec);
      if (validity.RowIsValid(row)) [[unlikely]] {
        ThrowDuplicateField(column->first);
      }
      validity.SetValid(row);
    }
  }
  // Trailing content would make the stored _source invalid JSON (and corrupt
  // the GET _doc envelope it gets embedded into verbatim).
  if (!doc.at_end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] has trailing content"));
  }
  if (!vectors.empty()) {
    SetString(sources, row, WithoutEsMembers(source, vectors));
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
    auto& vec = output.data[field.column];
    duckdb::FlatVector::ValidityMutable(vec).SetInvalid(row);
    if (IsPoint(field)) {
      for (auto& part : duckdb::StructVector::GetEntries(vec)) {
        duckdb::FlatVector::ValidityMutable(part).SetInvalid(row);
      }
    }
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
