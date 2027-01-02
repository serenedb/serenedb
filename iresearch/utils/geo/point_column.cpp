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

#include "iresearch/utils/geo/point_column.hpp"

#include <cstdint>
#include <limits>

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::geo {
namespace {

struct OnlyPoint {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    is_point = is_first && shape.type == duckdb::GeometryType::POINT;
    is_first = false;
  }

  void Part(const Vertices& vertices) noexcept {
    if (is_point && !vertices.IsEmpty(0)) {
      at = {vertices.X(0), vertices.Y(0)};
    }
  }

  void End() noexcept {}

  Point at{std::numeric_limits<double>::quiet_NaN(),
           std::numeric_limits<double>::quiet_NaN()};
  bool is_first = true;
  bool is_point = false;
};

}  // namespace

PointColumn::PointColumn(const duckdb::Vector& rows, duckdb::idx_t count)
  : _rows{rows} {
  if (const auto* points = _rows.Points()) {
    _xs = points->axes[0];
    _ys = points->axes[1];
    _sel = points->rows.sel;
    _validity = &points->rows.validity;
  } else if (rows.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    ReadConstant();
  } else {
    Decode(count);
  }
}

void PointColumn::ReadConstant() {
  if (!_rows.IsValid(0)) {
    return;
  }
  const GeometryRow row{_rows, 0};
  if (!row.IsPoint()) {
    return;
  }
  _constant = PointOf(row);
  if (_constant.empty) {
    _constant.at[0] = _constant.at[1] =
      std::numeric_limits<double>::quiet_NaN();
  }
  _xs = _constant.at.data();
  _ys = _constant.at.data() + 1;
  _sel = duckdb::ConstantVector::ZeroSelectionVector();
}

void PointColumn::Decode(duckdb::idx_t count) {
  for (duckdb::idx_t row = 0; row != count; ++row) {
    OnlyPoint found;
    const bool valid = _rows.IsValid(row);
    if (valid) {
      _rows.Read(row, found);
      if (!found.is_point) {
        _decoded.reset();
        return;
      }
    }
    if (!_decoded) {
      _decoded.emplace(count);
    }
    if (!valid) {
      _decoded->validity.SetInvalid(row);
      continue;
    }
    auto* const at = _decoded->coordinates.get() + row;
    at[0] = found.at.x;
    at[count] = found.at.y;
  }
  if (_decoded) {
    _xs = _decoded->coordinates.get();
    _ys = _xs + count;
    _sel = duckdb::FlatVector::IncrementalSelectionVector();
    _validity = &_decoded->validity;
  }
}

}  // namespace irs::geo
