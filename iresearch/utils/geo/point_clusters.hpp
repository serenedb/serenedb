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

#include <array>
#include <compare>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

inline constexpr uint32_t kNoOwner = static_cast<uint32_t>(-1);

class PointClusters {
 public:
  bool Find(std::span<const Box> places, const Box& bounds, double distance,
            size_t fewest, Parallel parallel, uint32_t* owners);

 private:
  struct Cell {
    auto operator<=>(const Cell&) const = default;

    int64_t column;
    int64_t line;
  };

  struct Place {
    uint64_t key;
    uint32_t row;
  };

  class Sweep;
  class Crowd;

  bool ChooseCells(const Box& bounds, double distance);
  Cell CellOf(const Point& at) const noexcept;
  void FillCells(std::span<const Box> places, Parallel parallel);
  void FindDense(size_t fewest, Parallel parallel);
  void MoveDenseFirst(uint32_t cell);
  void Unite(Parallel parallel);
  void NameOwners(Parallel parallel, uint32_t* owners);

  size_t CountNear(const Point& at, std::span<const Point> others,
                   size_t enough) const noexcept;
  bool IsNear(const Point& at, std::span<const Point> others) const noexcept {
    return CountNear(at, others, 1) != 0;
  }
  bool AreNear(std::span<const Point> left, std::span<const Point> right,
               Crowd& crowd) const;

  std::span<const Point> PointsOf(uint32_t cell) const noexcept {
    return std::span{_points}.subspan(_firsts[cell],
                                      _firsts[cell + 1] - _firsts[cell]);
  }
  std::span<const Point> DenseOf(uint32_t cell) const noexcept {
    return std::span{_points}.subspan(_firsts[cell],
                                      _dense_ends[cell] - _firsts[cell]);
  }

  Point _origin{};
  double _squared = 0;
  double _per_unit = 0;
  bool _are_exact = false;
  bool _fit_word = false;
  ScratchVector<Place> _places;
  ScratchVector<Point> _points;
  ScratchVector<uint32_t> _rows;
  std::vector<Cell> _cells;
  std::vector<uint32_t> _firsts;
  ScratchVector<uint8_t> _is_dense;
  ScratchVector<uint32_t> _dense_ends;
  ScratchVector<uint32_t> _lowest_rows;
  std::vector<uint32_t> _owners;
  containers::DisjointSets _clusters;
};

}  // namespace irs::geo
