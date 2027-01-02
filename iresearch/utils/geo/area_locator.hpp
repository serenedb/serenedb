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
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

enum class Role : uint8_t {
  Point,
  Line,
  Shell,
  Hole,
};

enum class Location : uint8_t {
  Interior,
  Boundary,
  Exterior,
};

struct Run {
  bool IsRing() const noexcept {
    return role == Role::Shell || role == Role::Hole;
  }

  Box box;
  uint32_t first;
  uint32_t size;
  uint32_t element;
  uint32_t polygonal;
  Role role;
};

struct Crossings {
  bool odd = false;
  bool on_edge = false;
};

Crossings CrossPath(const Vertices& path, const Point& point) noexcept;
Crossings CrossRing(const Vertices& ring, const Point& point) noexcept;

class PointInArea {
 public:
  PointInArea(const Point& point, bool all_finite) noexcept
    : _point{point}, _all_finite{all_finite} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) noexcept;
  void Part(const Vertices& ring) noexcept;
  void End() noexcept {}

  std::optional<Location> Found() noexcept;

 private:
  void EndPolygon() noexcept;

  Point _point;
  bool _all_finite;
  bool _is_area = true;
  bool _is_shell = false;
  bool _has_shell = false;
  bool _has_vertices = false;
  bool _is_inside = false;
  bool _is_on_edge = false;
  bool _is_found = false;
  bool _touches = false;
};

struct InAreas {
  Location Merged() const noexcept {
    if (inside) {
      return Location::Interior;
    }
    return boundaries == 0 ? Location::Exterior : Location::Boundary;
  }

  bool inside = false;
  uint32_t boundaries = 0;
};

class Stripes {
 public:
  Stripes(std::span<const Run> runs, const double* xs, const double* ys,
          const Box& bounds);

  InAreas Locate(const double* xs, const double* ys, const Point& point,
                 std::optional<uint32_t> skipped) const noexcept;

  void Prefetch(const Point& point) const noexcept {
    __builtin_prefetch(_stripes.data() + StripeOf(point.y));
  }

 private:
  static constexpr auto kInfinity = std::numeric_limits<float>::infinity();

  struct Chain {
    uint32_t first;
    uint32_t edges;
    uint32_t polygon;
    uint32_t polygonal;
  };

  struct Span {
    float Width() const noexcept { return high - low; }
    void Add(const Span& other) noexcept {
      low = std::min(low, other.low);
      high = std::max(high, other.high);
    }

    float low = kInfinity;
    float high = -kInfinity;
  };

  struct Piece {
    Span span;
    uint32_t polygon;
    bool crosses;
  };

  struct Stripe {
    std::optional<bool> IsInside(double x) const noexcept {
      if (x < edges.low || x > edges.high) {
        return false;
      }
      for (size_t gap = 0; gap != gaps.size(); ++gap) {
        if (x > gaps[gap].low && x < gaps[gap].high) {
          return (insides >> gap & 1) != 0;
        }
      }
      return std::nullopt;
    }

    uint32_t first_chain = 0;
    uint32_t insides = 0;
    Span edges = {-kInfinity, kInfinity};
    std::array<Span, 2> gaps;
  };

  uint32_t StripeOf(double y) const noexcept {
    const auto stripe = (y - _low) * _per_unit;
    return stripe > 0 ? static_cast<uint32_t>(
                          std::min(stripe, static_cast<double>(_last)))
                      : 0;
  }
  std::span<const Chain> ChainsOf(uint32_t stripe) const noexcept {
    const auto first = _stripes[stripe].first_chain;
    return std::span{_chains}.subspan(first,
                                      _stripes[stripe + 1].first_chain - first);
  }

  void Divide(std::span<const Run> runs, const double* ys);
  void FindGaps(const double* xs, const double* ys, const Box& bounds);
  void SetGaps(Stripe& stripe, std::span<const Piece> pieces,
               std::vector<Span>& spans) const;

  double _low;
  double _per_unit;
  uint32_t _last;
  std::vector<Stripe> _stripes;
  std::vector<Chain> _chains;
};

template<typename OnPolygon>
void ForEachPolygon(std::span<const Run> runs, OnPolygon&& on_polygon) {
  for (size_t at = 0; at != runs.size();) {
    if (runs[at].role != Role::Shell) {
      ++at;
      continue;
    }
    auto end = at + 1;
    while (end != runs.size() && runs[end].role == Role::Hole) {
      ++end;
    }
    if (!on_polygon(runs.subspan(at, end - at))) {
      return;
    }
    at = end;
  }
}

class AreaLocator {
 public:
  void Clear() noexcept {
    _located = 0;
    _stripes.reset();
  }

  InAreas Locate(std::span<const Run> rings, const double* xs, const double* ys,
                 const Box& bounds, const Point& point,
                 std::optional<uint32_t> skipped = std::nullopt);
  void Prepare(std::span<const Run> rings, const double* xs, const double* ys,
               const Box& bounds);
  const Stripes* Prepared() const noexcept {
    return _stripes ? &*_stripes : nullptr;
  }

 private:
  std::optional<Stripes> _stripes;
  uint32_t _located = 0;
};

}  // namespace irs::geo
