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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <tuple>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr uint32_t kLanes = 4;
constexpr size_t kDirections = 8;
using Lanes = simd::Vec<double, kLanes>;

template<typename Number>
IRS_FORCE_INLINE std::array<Number, kDirections> Outwards(
  const Number& x, const Number& y) noexcept {
  return {-x, y - x, y, x + y, x, x - y, -y, -x - y};
}

std::array<uint32_t, kDirections> FarthestInEachDirection(
  const double* xs, const double* ys, uint32_t count) noexcept {
  constexpr uint32_t kBlock = 16 * kLanes;
  auto most = Outwards(xs[0], ys[0]);
  std::array<uint32_t, kDirections> farthest{};
  for (uint32_t begin = 0; begin < count; begin += kBlock) {
    const auto end = std::min(begin + kBlock, count);
    std::array<Lanes, kDirections> own;
    for (size_t direction = 0; direction != kDirections; ++direction) {
      own[direction] = Lanes{} + most[direction];
    }
    auto at = begin;
    for (; at + kLanes <= end; at += kLanes) {
      const auto found =
        Outwards(simd::Load<Lanes>(xs + at), simd::Load<Lanes>(ys + at));
      for (size_t direction = 0; direction != kDirections; ++direction) {
        own[direction] = found[direction] > own[direction] ? found[direction]
                                                           : own[direction];
      }
    }
    bool has_farther = at != end;
    for (size_t direction = 0; direction != kDirections; ++direction) {
      has_farther |= simd::AnyLane(own[direction] > most[direction]);
    }
    for (at = begin; has_farther && at != end; ++at) {
      const auto found = Outwards(xs[at], ys[at]);
      for (size_t direction = 0; direction != kDirections; ++direction) {
        if (found[direction] > most[direction]) {
          most[direction] = found[direction];
          farthest[direction] = at;
        }
      }
    }
  }
  return farthest;
}

struct Octagon {
  struct Edge {
    Point from;
    double dx;
    double dy;
    double slack;
  };

  explicit Octagon(const PlaneShape& shape) {
    const auto [low, high] = shape.Bounds();
    const auto width = high.x - low.x;
    const auto height = high.y - low.y;
    const auto corners =
      FarthestInEachDirection(shape.Xs(), shape.Ys(), shape.VertexCount());
    auto from = shape.At(corners.back());
    for (const auto corner : corners) {
      const auto to = shape.At(corner);
      if (to == from) {
        continue;
      }
      constexpr double kRounding = 16 * std::numeric_limits<double>::epsilon();
      const auto dx = to.x - from.x;
      const auto dy = to.y - from.y;
      edges[count++] = {
        .from = from,
        .dx = dx,
        .dy = dy,
        .slack =
          kRounding * (std::abs(dx) * height + std::abs(dy) * width)};
      from = to;
    }
  }

  template<typename Number>
  IRS_FORCE_INLINE auto Holds(const Number& x, const Number& y) const noexcept {
    const auto is_inside = [&](const Edge& edge) {
      return edge.dx * (y - edge.from.y) - edge.dy * (x - edge.from.x) <
             -edge.slack;
    };
    auto inside = is_inside(edges[0]);
    for (size_t edge = 1; edge != count; ++edge) {
      inside &= is_inside(edges[edge]);
    }
    return inside;
  }

  std::array<Edge, kDirections> edges;
  size_t count = 0;
};

}  // namespace

void ConvexHull::CollectOutside(const PlaneShape& shape) {
  constexpr uint32_t kFewVertices = 64;
  const auto count = shape.VertexCount();
  const auto* const xs = shape.Xs();
  const auto* const ys = shape.Ys();
  _candidates.clear();
  const auto add = [&](uint32_t vertex) {
    _candidates.push_back({{xs[vertex], ys[vertex]}, vertex});
  };
  if (count < kFewVertices) {
    _candidates.reserve(count);
    for (uint32_t vertex = 0; vertex != count; ++vertex) {
      add(vertex);
    }
    return;
  }
  const Octagon octagon{shape};
  if (octagon.count == 0) {
    add(0);
    return;
  }
  uint32_t at = 0;
  for (; at + kLanes <= count; at += kLanes) {
    const uint32_t inside = simd::MoveMask(
      octagon.Holds(simd::Load<Lanes>(xs + at), simd::Load<Lanes>(ys + at)));
    for (auto outside = inside ^ ((1U << kLanes) - 1); outside != 0;
         outside &= outside - 1) {
      add(at + static_cast<uint32_t>(std::countr_zero(outside)));
    }
  }
  for (; at != count; ++at) {
    if (!octagon.Holds(xs[at], ys[at])) {
      add(at);
    }
  }
}

std::span<const HullVertex> ConvexHull::Compute(const PlaneShape& shape) {
  CollectOutside(shape);
  ordering::UnstableSort(
    std::span{_candidates}, [](const Candidate& left, const Candidate& right) {
      return std::tie(left.at.y, left.at.x, left.vertex) <
             std::tie(right.at.y, right.at.x, right.vertex);
    });
  _candidates.erase(
    std::unique(_candidates.begin(), _candidates.end(),
                [](const Candidate& left, const Candidate& right) {
                  return left.at == right.at;
                }),
    _candidates.end());
  _hull.clear();
  const auto count = _candidates.size();
  const auto add = [&](const Candidate& candidate, size_t least) {
    while (_hull.size() > least &&
           Side(_hull[_hull.size() - 2].at, _hull.back().at, candidate.at) >=
             0) {
      _hull.pop_back();
    }
    _hull.push_back({candidate.at, shape.ZAt(candidate.vertex)});
  };
  if (count < 3) {
    for (const auto& candidate : _candidates) {
      _hull.push_back({candidate.at, shape.ZAt(candidate.vertex)});
    }
    return _hull;
  }
  for (const auto& candidate : _candidates) {
    add(candidate, 1);
  }
  const auto left = _hull.size();
  for (auto at = count - 1; at-- != 0;) {
    add(_candidates[at], left);
  }
  if (_hull.size() == 3 && left == 2) {
    _hull.pop_back();
  }
  return _hull;
}

duckdb::string_t WriteHull(std::span<const HullVertex> hull, bool has_z,
                           ShapeWriter& writer) {
  using enum duckdb::GeometryType;
  const auto type = hull.size() == 1   ? POINT
                    : hull.size() == 2 ? LINESTRING
                                       : POLYGON;
  const auto* const first = duckdb::const_data_ptr_cast(hull.data());
  writer.Begin({type, has_z ? duckdb::VertexType::XYZ : duckdb::VertexType::XY},
               1);
  writer.Part(
    {{first, first + sizeof(double), first + 2 * sizeof(double), nullptr},
     sizeof(HullVertex),
     hull.size()});
  writer.End();
  return writer.Finish();
}

}  // namespace irs::geo
