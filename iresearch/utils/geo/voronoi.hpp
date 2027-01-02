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
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/triangulation.hpp"

namespace irs::geo {

class Voronoi {
 public:
  bool Read(std::span<const Point> sites, const Box& frame);

  void AddCells(PlaneResult& result);
  void AddEdges(LineSet& lines);

 private:
  enum class FrameSide : uint8_t {
    None,
    Bottom,
    Right,
    Top,
    Left,
  };

  struct End {
    Point at;
    FrameSide side;
  };

  struct Wall {
    End from;
    End to;
  };

  static constexpr uint32_t kNone = Triangulation::kNone;

  void FindCenters();
  std::optional<Wall> WallBetween(uint32_t site, uint32_t other, uint32_t right,
                                  uint32_t left) const;
  template<typename Wants, typename OnWall>
  void ForEachWall(uint32_t site, Wants&& wants, OnWall&& on_wall) const;
  void AddCell(uint32_t site, PlaneResult& result);
  Point CornerAfter(FrameSide side) const noexcept;
  FrameSide SideOf(const Point& at) const noexcept;
  bool Leaves(const Point& at, const Point& way) const noexcept;

  Triangulation _mesh;
  Box _frame = Box::Nothing();
  std::vector<uint32_t> _center_of;
  std::vector<Point> _centers;
  std::vector<uint32_t> _place;
  std::vector<Point> _ring;
  std::vector<uint32_t> _open;
};

}  // namespace irs::geo
