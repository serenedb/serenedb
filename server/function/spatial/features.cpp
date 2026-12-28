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

#include "server/function/spatial/features.hpp"

#include <memory>
#include <utility>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {
namespace {

std::optional<PropertyKind> KindOf(const LogicalType& type) {
  if (type.IsJSONType()) {
    return PropertyKind::Json;
  }
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return PropertyKind::Boolean;
    case LogicalTypeId::TINYINT:
      return PropertyKind::Int8;
    case LogicalTypeId::SMALLINT:
      return PropertyKind::Int16;
    case LogicalTypeId::INTEGER:
      return PropertyKind::Int32;
    case LogicalTypeId::BIGINT:
      return PropertyKind::Int64;
    case LogicalTypeId::FLOAT:
      return PropertyKind::Float;
    case LogicalTypeId::DOUBLE:
      return PropertyKind::Double;
    case LogicalTypeId::VARCHAR:
      return PropertyKind::Text;
    default:
      return std::nullopt;
  }
}

bool IsInteger(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
      return true;
    default:
      return false;
  }
}

idx_t FindGeometry(const child_list_t<LogicalType>& fields,
                   const LogicalType& row, const Value& name,
                   std::string_view function) {
  if (name.IsNull()) {
    for (idx_t at = 0; at != fields.size(); ++at) {
      if (fields[at].second.id() == LogicalTypeId::GEOMETRY) {
        return at;
      }
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("the rows of ", function, " have no geometry column"));
  }
  const auto& written = StringValue::Get(name);
  const auto match = FindField(row, written);
  if (!match || fields[match.position].second.id() != LogicalTypeId::GEOMETRY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("the rows of ", function,
                            " have no geometry column \"", written, "\""));
  }
  return match.position;
}

std::optional<idx_t> FindId(const child_list_t<LogicalType>& fields,
                            const LogicalType& row, const Value& name,
                            std::string_view function) {
  if (name.IsNull()) {
    return std::nullopt;
  }
  const auto& written = StringValue::Get(name);
  const auto match = FindField(row, written);
  if (!match || !IsInteger(fields[match.position].second)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("the rows of ", function,
                            " have no integer column \"", written, "\""));
  }
  return match.position;
}

}  // namespace

LogicalType TypeOfProperty(const LogicalType& type) {
  return KindOf(type) ? type : LogicalType{LogicalType::VARCHAR};
}

FeatureColumns BindFeatures(BindAggregateFunctionInput& input,
                            std::string_view function,
                            const Value& geometry_name, const Value& id_name,
                            LogicalType (*written_as)(const LogicalType&)) {
  auto& argument = input.GetArguments()[0];
  const auto row = argument->GetReturnType();
  if (row.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(function, " takes whole rows, not ", row.ToString()),
      ERR_HINT("Write ", function, "(q) FROM (SELECT ...) AS q."));
  }
  auto fields = StructType::GetChildTypes(row);
  const auto geometry = FindGeometry(fields, row, geometry_name, function);
  const auto id = FindId(fields, row, id_name, function);
  FeatureColumns columns;
  bool casts = false;
  for (idx_t at = 0; at != fields.size(); ++at) {
    auto& [name, type] = fields[at];
    columns.names.push_back(name.GetIdentifierName());
    if (at == geometry) {
      columns.kinds.push_back(PropertyKind::Geometry);
      continue;
    }
    if (at == id) {
      columns.kinds.push_back(PropertyKind::Id);
      casts |= type.id() != LogicalTypeId::BIGINT;
      type = LogicalType::BIGINT;
      continue;
    }
    auto written = written_as(type);
    casts |= written != type;
    type = std::move(written);
    columns.kinds.push_back(KindOf(type).value_or(PropertyKind::Text));
  }
  if (casts) {
    const auto type = LogicalType::STRUCT(std::move(fields));
    argument = BoundCastExpression::AddCastToType(input.GetClientContext(),
                                                  std::move(argument), type);
    input.GetBoundFunction().GetArguments()[0] = type;
  }
  return columns;
}

FeatureRows::FeatureRows(const Vector& rows, const FeatureColumns& columns) {
  rows.ToUnifiedFormat(_rows);
  const auto& fields = StructVector::GetEntries(rows);
  _properties.reserve(fields.size());
  for (uint32_t at = 0; at != fields.size(); ++at) {
    const auto kind = columns.kinds[at];
    if (kind == PropertyKind::Geometry) {
      _geometries.emplace(fields[at]);
    } else if (kind == PropertyKind::Id) {
      _id.emplace(fields[at], kind, at);
    } else {
      _properties.emplace_back(fields[at], kind, at);
    }
  }
}

}  // namespace duckdb
