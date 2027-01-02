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

#include "iresearch/utils/geo/outline.hpp"

#include <utility>

namespace irs::geo {

void Outline::AddLine(std::span<const Point> points, std::span<const double> zs,
                      uint32_t border) {
  _pieces.Add(points[_borders[border].from], zs[_borders[border].from]);
  while (border != kNone) {
    const auto end = _borders[border].to;
    _pieces.Add(points[end], zs[end]);
    border =
      _is_shared[end] != 0 ? kNone : std::exchange(_border_from[end], kNone);
  }
  _pieces.ReverseOpen();
  _pieces.Close({.area_on_right = 1});
}

bool Outline::Build(std::span<const Point> points, std::span<const double> zs,
                    bool has_z, PlaneResult& result) {
  result.Clear(has_z);
  if (IsEmpty()) {
    return true;
  }
  _border_from.assign(points.size(), kNone);
  _is_shared.assign(points.size(), 0);
  for (uint32_t border = 0; border != _borders.size(); ++border) {
    const auto from = _borders[border].from;
    _is_shared[from] |= _border_from[from] != kNone;
    _border_from[from] = border;
  }
  _pieces.Clear(has_z);
  for (uint32_t border = 0; border != _borders.size(); ++border) {
    if (_is_shared[_borders[border].from] != 0) {
      AddLine(points, zs, border);
    }
  }
  for (uint32_t border = 0; border != _borders.size(); ++border) {
    const auto from = _borders[border].from;
    if (_is_shared[from] == 0 && _border_from[from] != kNone) {
      _border_from[from] = kNone;
      AddLine(points, zs, border);
    }
  }
  if (!_graph.Build(_pieces)) {
    return false;
  }
  _in_area.resize(_graph.HalfCount());
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    const auto area = _graph.EdgeOf(half).claims[0].area_on_right;
    _in_area[half] = LineGraph::IsForward(half) ? area > 0 : area < 0;
  }
  if (!_rings.Build(_graph, _in_area)) {
    return false;
  }
  _rings.AddTo(result);
  return true;
}

}  // namespace irs::geo
