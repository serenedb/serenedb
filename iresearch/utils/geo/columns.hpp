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

#include <algorithm>
#include <array>
#include <cstring>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

class Columns {
 public:
  using Values = std::array<double, kAxes>;

  void Clear() noexcept {
    for (auto& axis : _axes) {
      axis.clear();
    }
  }

  duckdb::idx_t size() const noexcept { return _axes[0].size(); }

  void Resize(duckdb::idx_t size) {
    for (auto& axis : _axes) {
      axis.resize(size);
    }
  }

  double* Axis(size_t axis) noexcept { return _axes[axis].data(); }

  void Add(const std::array<double, kAxes>& vertex) {
    for (size_t axis = 0; axis != kAxes; ++axis) {
      _axes[axis].push_back(vertex[axis]);
    }
  }

  void Add(const Vertices& vertices, duckdb::idx_t vertex) {
    Add(At(vertices, vertex));
  }

  void Add(const Vertices& vertices) {
    const auto first = size();
    Resize(first + vertices.size());
    for (size_t axis = 0; axis != kAxes; ++axis) {
      auto* out = _axes[axis].data() + first;
      if (!vertices.Has(axis)) {
        std::fill_n(out, vertices.size(), 0.0);
      } else if (vertices.Stride() == sizeof(double)) {
        std::memcpy(out, vertices.Column(axis),
                    vertices.size() * sizeof(double));
      } else {
        for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
          out[at] = vertices.At(axis, at);
        }
      }
    }
  }

  static std::array<double, kAxes> At(const Vertices& vertices,
                                      duckdb::idx_t vertex) noexcept {
    std::array<double, kAxes> at;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      at[axis] = vertices.Has(axis) ? vertices.At(axis, vertex) : 0.0;
    }
    return at;
  }

  Vertices View() const noexcept {
    std::array<duckdb::const_data_ptr_t, kAxes> axes;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      axes[axis] = duckdb::const_data_ptr_cast(_axes[axis].data());
    }
    return {axes, sizeof(double), size()};
  }

 private:
  std::array<ScratchVector<double>, kAxes> _axes;
};

inline Vertices VerticesOf(const Vertex& vertex) noexcept {
  const auto* at = duckdb::const_data_ptr_cast(vertex.at.data());
  constexpr auto kWidth = sizeof(double);
  return {
    {at, at + kWidth, at + 2 * kWidth, at + 3 * kWidth}, sizeof(vertex.at), 1};
}

inline Vertices Slice(const Vertices& vertices, duckdb::idx_t first,
                      duckdb::idx_t count) noexcept {
  std::array<duckdb::const_data_ptr_t, kAxes> axes{};
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (vertices.Has(axis)) {
      axes[axis] = vertices.DataAt(axis, first);
    }
  }
  return {axes, vertices.Stride(), count};
}

}  // namespace irs::geo
