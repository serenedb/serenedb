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
#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct SpacePoint {
  friend SpacePoint operator+(const SpacePoint& a,
                              const SpacePoint& b) noexcept {
    return {a.x + b.x, a.y + b.y, a.z + b.z};
  }
  friend SpacePoint operator-(const SpacePoint& a,
                              const SpacePoint& b) noexcept {
    return {a.x - b.x, a.y - b.y, a.z - b.z};
  }
  friend SpacePoint operator*(double factor, const SpacePoint& a) noexcept {
    return {factor * a.x, factor * a.y, factor * a.z};
  }

  double Dot(const SpacePoint& other) const noexcept {
    return x * other.x + y * other.y + z * other.z;
  }
  SpacePoint Cross(const SpacePoint& other) const noexcept {
    return {y * other.z - z * other.y, z * other.x - x * other.z,
            x * other.y - y * other.x};
  }
  double Length() const noexcept { return std::sqrt(Dot(*this)); }

  double x;
  double y;
  double z;
};

struct SpaceBox {
  static constexpr SpaceBox Nothing() noexcept {
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    return {{kInfinity, kInfinity, kInfinity},
            {-kInfinity, -kInfinity, -kInfinity}};
  }

  void Add(const SpacePoint& point) noexcept {
    low = {std::min(low.x, point.x), std::min(low.y, point.y),
           std::min(low.z, point.z)};
    high = {std::max(high.x, point.x), std::max(high.y, point.y),
            std::max(high.z, point.z)};
  }

  double SquaredGap(const SpaceBox& other) const noexcept {
    const auto gap = [](double low, double high, double other_low,
                        double other_high) {
      const auto apart = std::max(low - other_high, other_low - high);
      return apart > 0 ? apart * apart : 0;
    };
    return gap(low.x, high.x, other.low.x, other.high.x) +
           gap(low.y, high.y, other.low.y, other.high.y) +
           gap(low.z, high.z, other.low.z, other.high.z);
  }

  double SquaredReach(const SpaceBox& other) const noexcept {
    const auto reach = [](double low, double high, double other_low,
                          double other_high) {
      const auto most = std::max(high - other_low, other_high - low);
      return most * most;
    };
    return reach(low.x, high.x, other.low.x, other.high.x) +
           reach(low.y, high.y, other.low.y, other.high.y) +
           reach(low.z, high.z, other.low.z, other.high.z);
  }

  SpacePoint low;
  SpacePoint high;
};

class SpaceShape {
 public:
  struct Leaf {
    SpaceBox box;
    uint32_t first;
    uint32_t edges;
    bool connected;
  };

  struct Ring {
    uint32_t first;
    uint32_t size;
  };

  struct Face {
    SpaceBox box;
    SpacePoint origin;
    SpacePoint normal;
    uint32_t first_ring;
    uint32_t rings;
  };

  void Read(const GeometryRow& row);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  bool IsEmpty() const noexcept { return _xs.empty(); }
  bool HasZ() const noexcept { return _has_z; }

  SpacePoint At(uint32_t vertex) const noexcept {
    return {_xs[vertex], _ys[vertex], _zs[vertex]};
  }
  std::span<const Leaf> Leaves() const noexcept { return _leaves; }
  std::span<const Face> Faces() const noexcept { return _faces; }

  bool IsOver(const Face& face, const SpacePoint& point) const noexcept;

 private:
  void AddLeaves(uint32_t first, uint32_t size, bool connected);
  void AddFace(uint32_t first_ring);

  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
  ScratchVector<double> _zs;
  std::vector<Leaf> _leaves;
  std::vector<Ring> _rings;
  std::vector<Face> _faces;
  duckdb::GeometryType _type = duckdb::GeometryType::POINT;
  uint32_t _rings_left = 0;
  uint32_t _first_ring = 0;
  bool _has_z = false;
};

struct SpaceNearest {
  double distance = std::numeric_limits<double>::infinity();
  SpacePoint left{};
  SpacePoint right{};
};

class SpaceDistance {
 public:
  static SpaceNearest Between(const SpaceShape& left, const SpaceShape& right,
                              double enough = 0);
  static SpaceNearest Farthest(const SpaceShape& left, const SpaceShape& right);
};

}  // namespace irs::geo
