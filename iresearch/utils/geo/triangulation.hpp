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

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

int SideOfCircle(const Point& a, const Point& b, const Point& c,
                 const Point& point) noexcept;

Point CircleCenter(const Point& a, const Point& b, const Point& c) noexcept;

class Triangulation {
 public:
  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  void Build(std::span<const Point> points);

  bool Fix(uint32_t from, uint32_t to, int32_t areas_on_left);
  void FixRing(uint32_t first, uint32_t size, int32_t areas_on_left,
               const char* function);

  bool IsFlat() const noexcept { return _corners.empty(); }

  uint32_t Halves() const noexcept {
    return static_cast<uint32_t>(_corners.size());
  }
  uint32_t Triangles() const noexcept { return Halves() / 3; }

  static constexpr uint32_t Next(uint32_t half) noexcept {
    return half % 3 == 2 ? half - 2 : half + 1;
  }
  static constexpr uint32_t Before(uint32_t half) noexcept {
    return half % 3 == 0 ? half + 2 : half - 1;
  }

  uint32_t Twin(uint32_t half) const noexcept { return _twins[half]; }
  uint32_t From(uint32_t half) const noexcept { return _corners[half]; }
  uint32_t To(uint32_t half) const noexcept { return _corners[Next(half)]; }
  bool IsFixed(uint32_t half) const noexcept {
    return !_walls.empty() && _walls[half].is_fixed;
  }

  static constexpr bool IsGhostCorner(uint32_t vertex) noexcept {
    return vertex == kGhost;
  }
  bool IsGhost(uint32_t triangle) const noexcept {
    const auto half = 3 * triangle;
    return IsGhostCorner(_corners[half]) || IsGhostCorner(_corners[half + 1]) ||
           IsGhostCorner(_corners[half + 2]);
  }

  bool AreOnCircle(uint32_t half) const noexcept {
    return SideOfCircle(_sites[_corners[half]], _sites[_corners[Next(half)]],
                        _sites[_corners[Before(half)]],
                        _sites[_corners[Before(Twin(half))]]) == 0;
  }

  const Point& At(uint32_t vertex) const noexcept { return _points[vertex]; }
  uint32_t Same(uint32_t vertex) const noexcept { return _same[vertex]; }
  std::span<const uint32_t> Chain() const noexcept { return _order; }

  void FindDepths(std::vector<int32_t>& depths) const;

 private:
  static constexpr uint32_t kGhost = static_cast<uint32_t>(-2);

  struct Wall {
    int32_t areas_on_left = 0;
    bool is_fixed = false;
  };

  struct Ends {
    uint32_t from;
    uint32_t to;
  };

  int SideOf(uint32_t from, uint32_t to, uint32_t vertex) const noexcept {
    return Side(_sites[from], _sites[to], _sites[vertex]);
  }
  bool IsAhead(uint32_t from, uint32_t to, uint32_t vertex) const noexcept;

  void Scale();
  void Order();
  bool FindFirst();
  void Insert(uint32_t vertex);
  uint32_t Locate(const Point& point) const noexcept;
  uint32_t AddTriangle(uint32_t a, uint32_t b, uint32_t c);
  void Link(uint32_t half, uint32_t twin) noexcept {
    _twins[half] = twin;
    _twins[twin] = half;
  }
  bool IsInCircle(uint32_t a, uint32_t b, uint32_t c,
                  uint32_t vertex) const noexcept;
  void Legalize();
  void Flip(uint32_t half) noexcept;
  uint32_t FindHalf(uint32_t from, uint32_t to) const noexcept;
  void AddWall(uint32_t half, int32_t areas_on_left) noexcept;
  bool Cross(uint32_t from, uint32_t to, uint32_t first, uint32_t& reached);
  bool Uncross(uint32_t from, uint32_t to, uint32_t reached);
  void ImproveCrossed();
  bool FixPiece(uint32_t from, uint32_t to, int32_t areas_on_left,
                uint32_t& reached);

  std::span<const Point> _points;
  std::span<const Point> _sites;
  std::vector<Point> _scaled;
  std::vector<uint32_t> _order;
  std::vector<uint32_t> _same;
  std::vector<uint32_t> _corners;
  std::vector<uint32_t> _twins;
  std::vector<uint32_t> _half_of;
  std::vector<Wall> _walls;
  std::vector<uint32_t> _open;
  std::vector<Ends> _crossed;
  std::vector<Ends> _added;
  uint32_t _last = 0;
};

}  // namespace irs::geo
