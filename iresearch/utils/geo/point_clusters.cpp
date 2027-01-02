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

#include "iresearch/utils/geo/point_clusters.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <numbers>
#include <utility>

#include "iresearch/utils/geo/triangulation.hpp"
#include "iresearch/utils/sort/parallel_radix_sort.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr size_t kRowsPerTask = size_t{1} << 14;
constexpr size_t kCellsPerTask = size_t{1} << 10;
constexpr auto kNowhere = std::numeric_limits<uint64_t>::max();
constexpr int64_t kReach = 2;

}  // namespace

class PointClusters::Sweep {
 public:
  Sweep(const PointClusters& clusters, size_t first)
    : _cells{clusters._cells}, _has_neighbours{!clusters._are_exact} {
    if (_has_neighbours) {
      for (size_t at = 0; at != _next.size(); ++at) {
        _next[at] = absl::c_lower_bound(_cells, Lowest(_cells[first], at)) -
                    _cells.begin();
      }
    }
  }

  std::span<const uint32_t> Near(uint32_t cell) {
    size_t near = 0;
    for (size_t at = 0; _has_neighbours && at != _next.size(); ++at) {
      const auto lowest = Lowest(_cells[cell], at);
      const Cell highest{lowest.column, lowest.line + 2 * kReach};
      auto& next = _next[at];
      while (next != _cells.size() && _cells[next] < lowest) {
        ++next;
      }
      for (auto other = next;
           other != _cells.size() && _cells[other] <= highest; ++other) {
        _near[near] = static_cast<uint32_t>(other);
        near += other != cell;
      }
    }
    return {_near.data(), near};
  }

 private:
  static constexpr size_t kSide = 2 * kReach + 1;

  static Cell Lowest(const Cell& cell, size_t at) noexcept {
    return {cell.column + static_cast<int64_t>(at) - kReach,
            cell.line - kReach};
  }

  std::span<const Cell> _cells;
  std::array<size_t, kSide> _next;
  std::array<uint32_t, kSide * kSide> _near;
  bool _has_neighbours;
};

class PointClusters::Crowd {
 public:
  bool AreNear(std::span<const Point> left, std::span<const Point> right,
               double squared) {
    _points.assign(left.begin(), left.end());
    _points.append_range(right);
    _mesh.Build(_points);
    const auto is_left = [&](uint32_t at) { return at < left.size(); };
    const auto meet = [&](uint32_t from, uint32_t to) {
      return is_left(from) != is_left(to) &&
             SquaredGap(_points[from], _points[to]) <= squared;
    };
    if (_mesh.IsFlat()) {
      const auto chain = _mesh.Chain();
      for (size_t at = 1; at < chain.size(); ++at) {
        if (meet(chain[at - 1], chain[at])) {
          return true;
        }
      }
      return false;
    }
    for (uint32_t half = 0; half != _mesh.Halves(); ++half) {
      const auto from = _mesh.From(half);
      const auto to = _mesh.To(half);
      if (!Triangulation::IsGhostCorner(from) &&
          !Triangulation::IsGhostCorner(to) && meet(from, to)) {
        return true;
      }
    }
    return false;
  }

 private:
  std::vector<Point> _points;
  Triangulation _mesh;
};

bool PointClusters::Find(std::span<const Box> places, const Box& bounds,
                         double distance, size_t fewest, Parallel parallel,
                         uint32_t* owners) {
  if (!ChooseCells(bounds, distance)) {
    return false;
  }
  FillCells(places, parallel);
  FindDense(fewest, parallel);
  Unite(parallel);
  NameOwners(parallel, owners);
  return true;
}

bool PointClusters::ChooseCells(const Box& bounds, double distance) {
  constexpr double kLeastSlack = 1e-6;
  constexpr double kMostSlack = 1e-2;
  constexpr double kRounding = 8 * std::numeric_limits<double>::epsilon();
  _origin = bounds.low;
  _squared = SquareWithin(distance);
  _are_exact = distance == 0;
  const auto width =
    std::max(bounds.high.x - bounds.low.x, bounds.high.y - bounds.low.y);
  const auto slack = kLeastSlack + kRounding * (width / distance);
  _per_unit = std::numbers::sqrt2 / (distance * (1 - slack));
  _fit_word = !_are_exact &&
              width * _per_unit < double{std::numeric_limits<uint32_t>::max()};
  return _are_exact || slack < kMostSlack;
}

PointClusters::Cell PointClusters::CellOf(const Point& at) const noexcept {
  if (_are_exact) {
    return {std::bit_cast<int64_t>(at.x + 0.0),
            std::bit_cast<int64_t>(at.y + 0.0)};
  }
  return {static_cast<int64_t>((at.x - _origin.x) * _per_unit),
          static_cast<int64_t>((at.y - _origin.y) * _per_unit)};
}

void PointClusters::FillCells(std::span<const Box> places, Parallel parallel) {
  _places.resize(places.size());
  ForEachRange(
    parallel, places.size(), kRowsPerTask, [&](size_t begin, size_t end) {
      for (auto row = begin; row != end; ++row) {
        auto key = kNowhere;
        if (_fit_word && !places[row].IsEmpty()) {
          const auto [column, line] = CellOf(places[row].low);
          key = static_cast<uint64_t>(column) << 32 | line;
        }
        _places[row] = {.key = key, .row = static_cast<uint32_t>(row)};
      }
    });
  if (_fit_word) {
    ordering::ParallelRadixSort(
      std::span{_places},
      ordering::OneWord{[](const Place& place) { return place.key; }},
      duckdb::Allocator::DefaultAllocator(), parallel);
  } else {
    ordering::UnstableSort(
      std::span{_places}, [&](const Place& left, const Place& right) {
        const auto& left_box = places[left.row];
        const auto& right_box = places[right.row];
        if (left_box.IsEmpty() || right_box.IsEmpty()) {
          return !left_box.IsEmpty() && right_box.IsEmpty();
        }
        return CellOf(left_box.low) < CellOf(right_box.low);
      });
  }
  const auto points = static_cast<size_t>(
    absl::c_partition_point(
      _places,
      [&](const Place& place) { return !places[place.row].IsEmpty(); }) -
    _places.begin());
  _points.resize(points);
  _rows.resize(points);
  ForEachRange(parallel, points, kRowsPerTask, [&](size_t begin, size_t end) {
    for (auto at = begin; at != end; ++at) {
      const auto row = _places[at].row;
      _rows[at] = row;
      _points[at] = places[row].low;
    }
  });
  _cells.clear();
  _firsts.clear();
  for (uint32_t at = 0; at != points; ++at) {
    const auto cell = CellOf(_points[at]);
    if (_cells.empty() || cell != _cells.back()) {
      _cells.push_back(cell);
      _firsts.push_back(at);
    }
  }
  _firsts.push_back(static_cast<uint32_t>(points));
}

size_t PointClusters::CountNear(const Point& at, std::span<const Point> others,
                                size_t enough) const noexcept {
  constexpr size_t kAtOnce = 64;
  size_t near = 0;
  while (near < enough && !others.empty()) {
    const auto some = others.first(std::min(kAtOnce, others.size()));
    uint32_t found = 0;
    for (const auto& other : some) {
      found += SquaredGap(at, other) <= _squared;
    }
    near += found;
    others = others.subspan(some.size());
  }
  return near;
}

void PointClusters::FindDense(size_t fewest, Parallel parallel) {
  const auto cells = _cells.size();
  _dense_ends.resize(cells);
  _lowest_rows.resize(cells);
  _is_dense.resize(_points.size());
  ForEachRange(parallel, cells, kCellsPerTask, [&](size_t begin, size_t end) {
    Sweep sweep{*this, begin};
    for (auto cell = static_cast<uint32_t>(begin); cell != end; ++cell) {
      const auto own = PointsOf(cell);
      const auto first = _firsts[cell];
      if (own.size() >= fewest) {
        _dense_ends[cell] = _firsts[cell + 1];
        continue;
      }
      _dense_ends[cell] = first;
      const auto near = sweep.Near(cell);
      auto reachable = own.size();
      for (const auto other : near) {
        reachable += PointsOf(other).size();
      }
      if (reachable < fewest) {
        continue;
      }
      for (size_t at = 0; at != own.size(); ++at) {
        auto found = own.size();
        for (const auto other : near) {
          found += CountNear(own[at], PointsOf(other), fewest - found);
          if (found >= fewest) {
            break;
          }
        }
        _is_dense[first + at] = found >= fewest;
        _dense_ends[cell] += found >= fewest;
      }
    }
  });
  ForEachRange(parallel, cells, kCellsPerTask, [&](size_t begin, size_t end) {
    for (auto cell = static_cast<uint32_t>(begin); cell != end; ++cell) {
      MoveDenseFirst(cell);
    }
  });
}

void PointClusters::MoveDenseFirst(uint32_t cell) {
  const auto first = _firsts[cell];
  const auto end = _firsts[cell + 1];
  const auto dense_end = _dense_ends[cell];
  if (first == dense_end) {
    return;
  }
  if (dense_end != end) {
    auto to = first;
    for (auto at = first; at != end; ++at) {
      if (_is_dense[at] != 0) {
        std::swap(_points[at], _points[to]);
        std::swap(_rows[at], _rows[to]);
        ++to;
      }
    }
  }
  _lowest_rows[cell] =
    *std::min_element(_rows.begin() + first, _rows.begin() + dense_end);
}

bool PointClusters::AreNear(std::span<const Point> left,
                            std::span<const Point> right, Crowd& crowd) const {
  constexpr size_t kFewTests = size_t{1} << 14;
  if (left.size() > right.size()) {
    std::swap(left, right);
  }
  const auto tried =
    left.first(std::min(left.size(), kFewTests / right.size() + 1));
  if (absl::c_any_of(
        tried, [&](const Point& point) { return IsNear(point, right); })) {
    return true;
  }
  return tried.size() != left.size() && crowd.AreNear(left, right, _squared);
}

void PointClusters::Unite(Parallel parallel) {
  const auto cells = _cells.size();
  _clusters.Reset(static_cast<uint32_t>(cells));
  ForEachRange(parallel, cells, kCellsPerTask, [&](size_t begin, size_t end) {
    Sweep sweep{*this, begin};
    Crowd crowd;
    for (auto cell = static_cast<uint32_t>(begin); cell != end; ++cell) {
      const auto own = DenseOf(cell);
      if (own.empty()) {
        continue;
      }
      for (const auto other : sweep.Near(cell)) {
        if (other > cell && !DenseOf(other).empty() &&
            _clusters.Find(cell) != _clusters.Find(other) &&
            AreNear(own, DenseOf(other), crowd)) {
          _clusters.UniteShared(cell, other);
        }
      }
    }
  });
}

void PointClusters::NameOwners(Parallel parallel, uint32_t* owners) {
  const auto cells = _cells.size();
  _owners.assign(cells, kNoOwner);
  for (uint32_t cell = 0; cell != cells; ++cell) {
    if (!DenseOf(cell).empty()) {
      auto& owner = _owners[_clusters.Find(cell)];
      owner = std::min(owner, _lowest_rows[cell]);
    }
  }
  const auto owner_of = [&](uint32_t cell) {
    return DenseOf(cell).empty() ? kNoOwner : _owners[_clusters.Find(cell)];
  };
  ForEachRange(parallel, cells, kCellsPerTask, [&](size_t begin, size_t end) {
    Sweep sweep{*this, begin};
    for (auto cell = static_cast<uint32_t>(begin); cell != end; ++cell) {
      const auto own = owner_of(cell);
      auto at = _firsts[cell];
      for (; at != _dense_ends[cell]; ++at) {
        owners[_rows[at]] = own;
      }
      if (at == _firsts[cell + 1]) {
        continue;
      }
      const auto near = sweep.Near(cell);
      for (; at != _firsts[cell + 1]; ++at) {
        auto best = own;
        for (const auto other : near) {
          const auto owner = owner_of(other);
          if (owner < best && IsNear(_points[at], DenseOf(other))) {
            best = owner;
          }
        }
        owners[_rows[at]] = best;
      }
    }
  });
}

}  // namespace irs::geo
