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

#include <cmath>
#include <iresearch/common/vector/constant_vector.hpp>

#include "iresearch/geo/evaluate.hpp"
#include "iresearch/geo/plane.hpp"

namespace irs::geo {

class PointColumn {
 public:
  explicit PointColumn(const duckdb::Vector& rows) : _rows{rows} {
    if (const auto* points = _rows.Points()) {
      _xs = points->axes[0];
      _ys = points->axes[1];
      _sel = points->rows.sel;
      _validity = &points->rows.validity;
      return;
    }
    if (rows.GetVectorType() != duckdb::VectorType::CONSTANT_VECTOR ||
        !_rows.IsValid(0)) {
      return;
    }
    const GeometryRow row{_rows, 0};
    if (row.IsPoint()) {
      _constant = PointOf(row);
      if (_constant.empty) {
        _constant.at[0] = _constant.at[1] = kNaN;
      }
      _xs = _constant.at.data();
      _ys = _constant.at.data() + 1;
      _sel = duckdb::ConstantVector::ZeroSelectionVector();
    }
  }

  PointColumn(const PointColumn&) = delete;
  PointColumn& operator=(const PointColumn&) = delete;

  bool IsReadable() const noexcept { return _xs != nullptr; }

  bool IsValid(duckdb::idx_t row) const {
    return !_validity || _validity->RowIsValid(_sel->get_index(row));
  }

  Point At(duckdb::idx_t row) const {
    const auto at = _sel->get_index(row);
    return {_xs[at], _ys[at]};
  }

  static bool IsEmpty(const Point& point) noexcept {
    return std::isnan(point.x) && std::isnan(point.y);
  }

 private:
  static constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();

  GeometryRows _rows;
  Vertex _constant;
  const double* _xs = nullptr;
  const double* _ys = nullptr;
  const duckdb::SelectionVector* _sel = nullptr;
  const duckdb::ValidityMask* _validity = nullptr;
};

}  // namespace irs::geo
