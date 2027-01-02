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

#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

enum class PropertyKind : uint8_t {
  Geometry,
  Id,
  Boolean,
  Int8,
  Int16,
  Int32,
  Int64,
  Float,
  Double,
  Text,
  Json,
};

struct FeatureColumns {
  bool operator==(const FeatureColumns&) const = default;

  std::vector<PropertyKind> kinds;
  std::vector<std::string> names;
};

idx_t FindShapeColumn(const LogicalType& row, const Value& name,
                      std::string_view function);

LogicalType TypeOfProperty(const LogicalType& type);

FeatureColumns BindFeatures(
  BindAggregateFunctionInput& input, std::string_view function,
  const Value& geometry_name, const Value& id_name = Value{},
  LogicalType (*written_as)(const LogicalType&) = TypeOfProperty);

class PropertyColumn {
 public:
  PropertyColumn(const Vector& vector, PropertyKind kind, uint32_t field)
    : _kind{kind}, _field{field} {
    vector.ToUnifiedFormat(_format);
  }

  PropertyKind Kind() const noexcept { return _kind; }
  uint32_t Field() const noexcept { return _field; }

  template<typename OnValue>
  void Visit(idx_t row, OnValue&& on_value) const {
    const auto at = _format.sel->get_index(row);
    if (!_format.validity.RowIsValid(at)) {
      return;
    }
    switch (_kind) {
      case PropertyKind::Boolean:
        on_value(Get<bool>(at));
        break;
      case PropertyKind::Int8:
        on_value(int64_t{Get<int8_t>(at)});
        break;
      case PropertyKind::Int16:
        on_value(int64_t{Get<int16_t>(at)});
        break;
      case PropertyKind::Int32:
        on_value(int64_t{Get<int32_t>(at)});
        break;
      case PropertyKind::Id:
      case PropertyKind::Int64:
        on_value(Get<int64_t>(at));
        break;
      case PropertyKind::Float:
        on_value(Get<float>(at));
        break;
      case PropertyKind::Double:
        on_value(Get<double>(at));
        break;
      default:
        on_value(Get<string_t>(at).AsView());
    }
  }

 private:
  template<typename T>
  const T& Get(idx_t at) const {
    return UnifiedVectorFormat::GetData<T>(_format)[at];
  }

  UnifiedVectorFormat _format;
  PropertyKind _kind;
  uint32_t _field;
};

class FeatureRows {
 public:
  FeatureRows(const Vector& rows, const FeatureColumns& columns);

  std::optional<idx_t> Find(idx_t row) const {
    const auto at = _rows.sel->get_index(row);
    return _rows.validity.RowIsValid(at) && _geometries->IsValid(at)
             ? std::optional{at}
             : std::nullopt;
  }

  irs::geo::GeometryRow Geometry(idx_t at) const { return {*_geometries, at}; }

  const std::optional<PropertyColumn>& Id() const noexcept { return _id; }
  std::span<const PropertyColumn> Properties() const noexcept {
    return _properties;
  }

 private:
  UnifiedVectorFormat _rows;
  std::optional<irs::geo::GeometryRows> _geometries;
  std::optional<PropertyColumn> _id;
  std::vector<PropertyColumn> _properties;
};

}  // namespace duckdb
