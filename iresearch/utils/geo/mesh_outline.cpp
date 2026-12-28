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

#include "iresearch/utils/geo/mesh_outline.hpp"

#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace irs::geo {

void MeshOutline::AddLine(const Triangulation& mesh, const Sites& sites,
                          uint32_t half) {
  const auto add = [&](uint32_t site) {
    _pieces.Add(sites.At(site), sites.ZAt(site));
  };
  add(mesh.From(half));
  while (half != kNone) {
    const auto end = mesh.To(half);
    add(end);
    half =
      _is_shared[end] != 0 ? kNone : std::exchange(_border_from[end], kNone);
  }
  _pieces.ReverseOpen();
  _pieces.Close({.area_on_right = 1});
}

void MeshOutline::Compute(const Triangulation& mesh, const Sites& sites,
                          std::span<const uint8_t> is_in, bool has_z,
                          PlaneResult& result) {
  const auto count = sites.Points().size();
  _borders.clear();
  _border_from.assign(count, kNone);
  _is_shared.assign(count, 0);
  for (uint32_t half = 0; half != mesh.Halves(); ++half) {
    if (is_in[half / 3] == 0 || is_in[mesh.Twin(half) / 3] != 0) {
      continue;
    }
    _borders.push_back(half);
    auto& first = _border_from[mesh.From(half)];
    _is_shared[mesh.From(half)] |= first != kNone;
    first = half;
  }
  _pieces.Clear(has_z);
  for (const auto half : _borders) {
    if (_is_shared[mesh.From(half)] != 0) {
      AddLine(mesh, sites, half);
    }
  }
  for (const auto half : _borders) {
    const auto site = mesh.From(half);
    if (_is_shared[site] == 0 && _border_from[site] != kNone) {
      _border_from[site] = kNone;
      AddLine(mesh, sites, half);
    }
  }
  result.Clear(has_z);
  if (_pieces.Lines().empty()) {
    return;
  }
  [[maybe_unused]] const bool is_graph = _graph.Build(_pieces);
  SDB_ASSERT(is_graph);
  _in_area.resize(_graph.HalfCount());
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    _in_area[half] = (_graph.EdgeOf(half).claims[0].area_on_right > 0) ==
                     LineGraph::IsForward(half);
  }
  [[maybe_unused]] const bool is_built = _rings.Build(_graph, _in_area);
  SDB_ASSERT(is_built);
  _rings.AddTo(result);
}

}  // namespace irs::geo
