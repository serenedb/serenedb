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

#include "iresearch/utils/geo/hull.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>

namespace irs::geo {

void ConvexHull::Prune() {
  constexpr size_t kFewVertices = 64;
  if (_vertices.size() < kFewVertices) {
    return;
  }
  std::array<const HullVertex*, 8> extremes;
  extremes.fill(&_vertices.front());
  const auto further = [&](size_t at, const HullVertex& vertex, double value,
                           double known) {
    if (value > known) {
      extremes[at] = &vertex;
    }
  };
  for (const auto& vertex : _vertices) {
    const auto& [x, y] = vertex.at;
    further(0, vertex, -x, -extremes[0]->at.x);
    further(1, vertex, y - x, extremes[1]->at.y - extremes[1]->at.x);
    further(2, vertex, y, extremes[2]->at.y);
    further(3, vertex, x + y, extremes[3]->at.x + extremes[3]->at.y);
    further(4, vertex, x, extremes[4]->at.x);
    further(5, vertex, x - y, extremes[5]->at.x - extremes[5]->at.y);
    further(6, vertex, -y, -extremes[6]->at.y);
    further(7, vertex, -x - y, -extremes[7]->at.x - extremes[7]->at.y);
  }
  std::array<Point, 9> ring;
  size_t size = 0;
  for (const auto* extreme : extremes) {
    if (size == 0 || ring[size - 1] != extreme->at) {
      ring[size++] = extreme->at;
    }
  }
  if (size > 1 && ring[size - 1] == ring[0]) {
    --size;
  }
  if (size < 3) {
    return;
  }
  ring[size] = ring[0];
  std::erase_if(_vertices, [&](const HullVertex& vertex) {
    for (size_t at = 0; at != size; ++at) {
      if (Side(ring[at], ring[at + 1], vertex.at) >= 0) {
        return false;
      }
    }
    return true;
  });
}

std::span<const HullVertex> ConvexHull::Compute(const PlaneShape& shape) {
  _vertices.clear();
  _vertices.reserve(shape.VertexCount());
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    _vertices.push_back({shape.At(at), shape.ZAt(at)});
  }
  Prune();
  absl::c_stable_sort(_vertices,
                      [](const HullVertex& left, const HullVertex& right) {
                        return left.at.y != right.at.y ? left.at.y < right.at.y
                                                       : left.at.x < right.at.x;
                      });
  _vertices.erase(
    std::unique(_vertices.begin(), _vertices.end(),
                [](const HullVertex& left, const HullVertex& right) {
                  return left.at == right.at;
                }),
    _vertices.end());
  _hull.clear();
  const auto count = _vertices.size();
  if (count < 3) {
    _hull = _vertices;
    return _hull;
  }
  const auto add = [&](const HullVertex& vertex, size_t least) {
    while (_hull.size() > least &&
           Side(_hull[_hull.size() - 2].at, _hull.back().at, vertex.at) >= 0) {
      _hull.pop_back();
    }
    _hull.push_back(vertex);
  };
  for (const auto& vertex : _vertices) {
    add(vertex, 1);
  }
  const auto left = _hull.size();
  for (auto at = count - 1; at-- != 0;) {
    add(_vertices[at], left);
  }
  if (_hull.size() == 3 && left == 2) {
    _hull.pop_back();
  }
  return _hull;
}

}  // namespace irs::geo
