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
#include <memory>
#include <optional>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace irs::geo {

class PointColumn {
 public:
  PointColumn(const GeometryRows& rows, duckdb::idx_t count);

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
  struct Decoded {
    explicit Decoded(duckdb::idx_t count)
      : coordinates{std::make_unique_for_overwrite<double[]>(2 * count)},
        validity{count} {}

    std::unique_ptr<double[]> coordinates;
    duckdb::ValidityMask validity;
  };

  void ReadConstant(const GeometryRows& rows);
  void Decode(const GeometryRows& rows, duckdb::idx_t count);

  std::optional<Decoded> _decoded;
  Vertex _constant;
  const double* _xs = nullptr;
  const double* _ys = nullptr;
  const duckdb::SelectionVector* _sel = nullptr;
  const duckdb::ValidityMask* _validity = nullptr;
};

}  // namespace irs::geo
