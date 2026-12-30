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

#include "iresearch/utils/geo/coverage.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <numeric>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

void Coverage::Clear() {
  _shape.Clear();
  _types.clear();
  _first_runs.assign(1, 0);
  _row_of.clear();
}

void Coverage::AddNothing() {
  _types.push_back(duckdb::GeometryType::INVALID);
  _first_runs.push_back(_first_runs.back());
}

void Coverage::Add(const GeometryRow& row) {
  using enum duckdb::GeometryType;
  const auto type = row.Shape().type;
  if (type != POLYGON && type != MULTIPOLYGON) {
    AddNothing();
    return;
  }
  row.Read(RingsWithInside{_shape});
  const auto own = static_cast<uint32_t>(_types.size());
  const auto runs = static_cast<uint32_t>(_shape.Runs().size());
  _types.push_back(type);
  _first_runs.push_back(runs);
  _row_of.resize(runs, own);
}

void Coverage::Finish() {
  const auto count = _shape.VertexCount();
  _order.resize(count);
  absl::c_iota(_order, 0U);
  ordering::UnstableSort(std::span{_order}, [&](uint32_t left, uint32_t right) {
    const auto from = _shape.At(left);
    const auto to = _shape.At(right);
    return from != to ? from < to : left < right;
  });
  _ids.resize(count);
  _points.clear();
  _zs.clear();
  _first_at.clear();
  for (uint32_t place = 0; place != count; ++place) {
    const auto vertex = _order[place];
    const auto at = _shape.At(vertex);
    if (_points.empty() || _points.back() != at) {
      _points.push_back(at);
      _zs.push_back(_shape.ZAt(vertex));
      _first_at.push_back(place);
    }
    _ids[vertex] = static_cast<uint32_t>(_points.size() - 1);
  }
  _first_at.push_back(count);
  _run_at.resize(count);
  _sides.clear();
  _sides.reserve(count);
  for (uint32_t run = 0; run != _shape.Runs().size(); ++run) {
    const auto& ring = _shape.Runs()[run];
    const bool on_right = IsAreaOnRight(run);
    _run_at[ring.first + ring.size - 1] = run;
    for (auto vertex = ring.first; vertex + 1 != ring.first + ring.size;
         ++vertex) {
      _run_at[vertex] = run;
      const auto from = _ids[vertex];
      const auto to = _ids[vertex + 1];
      _sides.push_back(on_right ? Side{from, to, vertex}
                                : Side{to, from, vertex});
    }
  }
  ordering::UnstableSort(
    std::span{_sides}, [](const Side& left, const Side& right) {
      return left.Key() != right.Key() ? left.Key() < right.Key()
                                       : left.vertex < right.vertex;
    });
}

bool Coverage::Unite(PlaneResult& result) {
  _outline.Clear();
  for (size_t at = 0; at != _sides.size();) {
    auto end = at;
    int32_t forward = 0;
    while (end != _sides.size() && _sides[end].Key() == _sides[at].Key()) {
      forward += _sides[end++].IsForward() ? 1 : -1;
    }
    const auto& [from, to, vertex] = _sides[at];
    const auto [low, high] = std::minmax(from, to);
    if (forward > 1 || forward < -1) {
      return false;
    }
    if (forward == 1) {
      _outline.AddWithAreaOnLeft(high, low);
    } else if (forward == -1) {
      _outline.AddWithAreaOnLeft(low, high);
    }
    at = end;
  }
  return _outline.Build(_points, _zs, _shape.HasZ(), result);
}

}  // namespace irs::geo
