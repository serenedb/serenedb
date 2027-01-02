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

#include "iresearch/utils/geo/evaluate.hpp"

#include <algorithm>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::geo {

using duckdb::idx_t;

ResultColumn<Vertex>::ResultColumn(duckdb::Vector& result,
                                   duckdb::VectorType type, idx_t rows)
  : _result{result}, _rows{rows}, _type{type}, _valid{rows} {
  AddAxis(0);
  AddAxis(1);
}

void ResultColumn<Vertex>::AddAxis(size_t axis) {
  auto& values = _axes[axis].emplace(duckdb::LogicalType::DOUBLE, _rows);
  _values[axis] = duckdb::FlatVector::GetDataMutableUnsafe<double>(values);
  std::fill_n(_values[axis], axis < 2 ? 0 : _rows, 0);
}

void ResultColumn<Vertex>::AddKind(uint8_t code) {
  for (size_t axis = 2; axis != kAxes; ++axis) {
    if (!_values[axis] &&
        HasAxis(duckdb::GeometryShape::Of(code).vertex, axis)) {
      AddAxis(axis);
    }
  }
  if (_code != 0 && !_codes) {
    auto& kinds = _kinds.emplace(duckdb::LogicalType::UTINYINT, _rows);
    duckdb::FlatVector::SetSize(kinds, _rows);
    _codes = duckdb::FlatVector::GetDataMutableUnsafe<uint8_t>(kinds);
    std::fill_n(_codes, _rows, _code);
  }
  _code = code;
}

void ResultColumn<Vertex>::Finish(idx_t count) {
  if (_type == duckdb::VectorType::CONSTANT_VECTOR || _code == 0) {
    _result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    if (_code == 0) {
      duckdb::ConstantVector::SetNull(_result, duckdb::count_t{count});
      return;
    }
    Vertex vertex{.axes = duckdb::GeometryShape::Of(_code).vertex,
                  .empty = false};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      vertex.at[axis] = _values[axis] ? _values[axis][0] : 0;
    }
    ShapeWriter writer{duckdb::StringVector::GetStringHeap(_result)};
    *duckdb::FlatVector::GetDataMutableUnsafe<duckdb::string_t>(_result) =
      writer.Point(vertex);
    duckdb::FlatVector::SetSize(_result, count);
    return;
  }
  std::vector<duckdb::Vector> axes;
  axes.reserve(kAxes);
  auto of = duckdb::GeometryAxes::None();
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (_axes[axis]) {
      duckdb::FlatVector::SetSize(*_axes[axis], count);
      axes.push_back(std::move(*_axes[axis]));
      of |= duckdb::GeometryAxes::Of(axis);
    }
  }
  MakeShapes(_kinds ? *std::move(_kinds)
                    : duckdb::Vector{duckdb::Value::UTINYINT(_code),
                                     duckdb::count_t{count}},
             StructOfAxes(of, std::move(axes), std::move(_valid), count), count,
             _result);
}

}  // namespace irs::geo
