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

#include <absl/algorithm/container.h>
#include <s2/s1chord_angle.h>
#include <s2/s2cell_id.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/cell_coverer.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geo_options.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/point_column.hpp"

namespace irs::geo {

struct PlaneCells {
  static int ScaleOf(const Box& box) noexcept;
  static S2CellId At(int scale, const Point& point) noexcept;
  static Box BoxOf(S2CellId cell) noexcept;
};

struct NumberRange {
  static constexpr NumberRange Of(uint64_t number) noexcept {
    return {number, number};
  }
  static NumberRange Within(S2CellId cell) noexcept {
    return {cell.range_min().id(), cell.range_max().id()};
  }

  bool operator==(const NumberRange&) const = default;

  uint64_t first;
  uint64_t last;
};

struct FoundCells {
  bool Touches(const FoundCells& next) const noexcept {
    const bool ends_in_leaf = numbers.last % 2 != 0;
    return next.numbers.first <= numbers.last + (ends_in_leaf ? 2 : 1);
  }

  NumberRange numbers;
  uint64_t rows = 0;
  bool are_inside = false;
};

class StoredCells {
 public:
  enum class Space : uint8_t {
    Plane,
    Globe,
  };

  enum class Mark : uint8_t {
    Empty = 1,
    Anywhere = 2,
    Wide = 3,
    CentroidAside = 4,
  };

  static constexpr uint64_t NumberOf(Mark mark) noexcept {
    constexpr uint64_t kUnusedFace = 7;
    return kUnusedFace << S2CellId::kPosBits | static_cast<uint64_t>(mark);
  }

  StoredCells(const GeoOptions& options, Space space) noexcept
    : _max_cells{options.max_cells}, _space{space} {}

  std::span<const uint64_t> Read(const GeometryRow& row);

  bool ReadPoints(const duckdb::Vector& rows, duckdb::idx_t count,
                  std::vector<uint64_t>& numbers) const;

  size_t MemoryUsage() const noexcept {
    return _cells.capacity() * sizeof(S2CellId) +
           _numbers.capacity() * sizeof(uint64_t);
  }

 private:
  uint32_t MostFor(const GeometryRow& row, size_t vertices) const noexcept;
  void ReadOnPlane(const GeometryRow& row);
  void ReadOnGlobe(const GeometryRow& row);
  void Add(Mark mark) { _numbers.push_back(NumberOf(mark)); }
  void AddCells();

  int32_t _max_cells;
  Space _space;
  ShapeCoverer _coverer;
  GlobeShape _shape;
  std::vector<S2CellId> _cells;
  std::vector<uint64_t> _numbers;
};

enum class Extent : uint8_t {
  Shape,
  Centroid,
  Vertex,
  Box,
  Left,
  Right,
  Below,
  Above,
  Farthest,
};

struct SearchedRows {
  bool points_only;
  bool roughly = false;
  bool match_inside = false;
  double corners = 1;
  double threads = 1;
  double share_to_check = 1;
  uint64_t least_inside = 0;
};

struct Effort {
  void Follow(const SearchedRows& rows) noexcept {
    constexpr double kRows = 3000;
    constexpr uint64_t kLeast = 4;
    const auto worth = kRows / std::max(rows.corners * rows.corners, 1.0);
    if (worth < static_cast<double>(rows_to_split)) {
      rows_to_split = std::max(static_cast<uint64_t>(worth), kLeast);
      fewest_rows = std::min(fewest_rows, rows_to_split / kLeast);
      least_together = std::min(least_together, 2 * rows_to_split);
    }
    constexpr double kFewThreads = 4;
    if (const auto coarser = std::min(rows.threads / kFewThreads, coarsest);
        coarser > 1) {
      rows_to_split =
        static_cast<uint64_t>(coarser * static_cast<double>(rows_to_split));
      joins_ends |= rows.points_only;
    }
    if (rows.roughly) {
      rows_to_split = std::numeric_limits<uint64_t>::max();
    }
  }

  uint64_t rows_to_split = 64;
  uint64_t fewest_rows = 16;
  uint64_t least_together = 128;
  uint64_t sure_per_unsure = 16;
  uint64_t nearest_at_once = 64;
  double coarsest = 4;
  bool joins_ends = false;
};

struct SearchReach {
  static SearchReach Of(const Globe& globe, double distance);

  S1ChordAngle farthest;
  double certain = 0;
};

class CellRegion {
 public:
  virtual ~CellRegion() = default;

  virtual bool MayMeet(S2CellId cell) = 0;
  virtual bool Covers(S2CellId cell) = 0;
  virtual double DistanceTo(S2CellId cell) = 0;
  virtual Effort WorthwhileEffort() const noexcept { return {}; }

  Effort EffortFor(const SearchedRows& rows) const noexcept {
    auto effort = WorthwhileEffort();
    effort.Follow(rows);
    return effort;
  }
};

class CellSearch {
 public:
  using ptr = std::shared_ptr<const CellSearch>;
  using Mark = StoredCells::Mark;

  static ptr OnPlane(const GeometryRow& shape, Extent extent, double distance);
  static ptr OnGlobe(const GeometryRow& shape, Extent extent,
                     const SearchReach& reach);
  static ptr OnMapOfGlobe(const GeometryRow& shape, Extent extent,
                          const SearchReach& reach);

  virtual ~CellSearch() = default;

  bool operator==(const CellSearch& other) const noexcept {
    return _asked == other._asked;
  }

  std::span<const Mark> Marks() const noexcept { return _marks; }
  bool ReadsLonLat() const noexcept {
    return _asked.on_globe && _asked.space == StoredCells::Space::Plane;
  }

  virtual std::unique_ptr<CellRegion> Open(bool points_only) const = 0;

  template<typename CountRows>
  std::vector<FoundCells> Cover(CellRegion& region, const SearchedRows& rows_of,
                                CountRows&& count_rows) const {
    struct Unsure {
      uint64_t rows;
      uint64_t held;
      S2CellId cell;
    };
    const auto fewer = [](const Unsure& l, const Unsure& r) {
      return l.rows < r.rows;
    };
    const auto effort = region.EffortFor(rows_of);
    std::vector<FoundCells> found;
    std::vector<Unsure> unsure;
    uint64_t inside_rows = 0;
    uint64_t taken_rows = 0;
    uint64_t unsure_rows = 0;
    const auto visit = [&](S2CellId cell) {
      const auto range = NumberRange::Within(cell);
      const uint64_t held = count_rows(range);
      if (held == 0) {
        return;
      }
      const auto rows = static_cast<uint64_t>(
        std::ceil(static_cast<double>(held) * rows_of.share_to_check));
      const bool is_small = rows <= effort.fewest_rows || cell.is_leaf();
      if (is_small || region.Covers(cell)) {
        const bool are_inside = !is_small && rows_of.match_inside;
        taken_rows += rows;
        inside_rows += are_inside ? rows : 0;
        found.push_back({range, held, are_inside});
      } else {
        unsure_rows += rows;
        unsure.push_back({rows, held, cell});
        absl::c_push_heap(unsure, fewer);
      }
    };
    for (const auto cell : _first) {
      if (!rows_of.points_only) {
        AddLarger(cell, found);
      }
      visit(cell);
    }
    const auto knows_enough = [&] {
      return inside_rows >= rows_of.least_inside &&
             2 * inside_rows >= taken_rows + unsure_rows;
    };
    const auto is_worth_it = [&](uint64_t rows) {
      const auto parts = (taken_rows + unsure_rows) / kParts;
      if (rows_of.match_inside && knows_enough()) {
        return rows > std::clamp(parts, effort.fewest_rows,
                                 std::min(effort.rows_to_split, kMostDoubtful));
      }
      return rows >
               std::clamp(parts, effort.fewest_rows, effort.rows_to_split) &&
             unsure_rows > taken_rows / effort.sure_per_unsure;
    };
    for (size_t splits = 0; splits != kMostSplits && !unsure.empty() &&
                            is_worth_it(unsure.front().rows);
         ++splits) {
      absl::c_pop_heap(unsure, fewer);
      const auto [rows, held, cell] = unsure.back();
      unsure.pop_back();
      unsure_rows -= rows;
      bool is_own_next = !rows_of.points_only;
      ForEachChild(cell, [&](S2CellId child) {
        if (is_own_next && child > cell) {
          is_own_next = false;
          const auto own = NumberRange::Of(cell.id());
          if (const uint64_t own_rows = count_rows(own); own_rows != 0) {
            found.push_back({own, own_rows});
          }
        }
        if (region.MayMeet(child)) {
          visit(child);
        }
      });
    }
    for (const auto& left : unsure) {
      found.push_back({NumberRange::Within(left.cell), left.held});
    }
    Merge(found, knows_enough() ? effort.least_together
                                : std::numeric_limits<uint64_t>::max());
    return found;
  }

  template<typename CountRows, typename Take, typename Wants>
  void WalkOutwards(CellRegion& region, bool points_only,
                    CountRows&& count_rows, Take&& take, Wants&& wants) const {
    struct Ahead {
      double distance;
      S2CellId cell;
    };
    const auto farther = [](const Ahead& l, const Ahead& r) {
      return l.distance > r.distance;
    };
    const auto few = region.WorthwhileEffort().nearest_at_once;
    std::vector<Ahead> ahead;
    const auto add = [&](S2CellId cell) {
      ahead.push_back({region.DistanceTo(cell), cell});
      absl::c_push_heap(ahead, farther);
    };
    for (int face = 0; face != S2CellId::kNumFaces; ++face) {
      add(S2CellId::FromFace(face));
    }
    while (!ahead.empty() && wants(ahead.front().distance)) {
      absl::c_pop_heap(ahead, farther);
      const auto cell = ahead.back().cell;
      ahead.pop_back();
      const auto range = NumberRange::Within(cell);
      const uint64_t rows = count_rows(range);
      if (rows == 0) {
        continue;
      }
      if (rows <= few || cell.is_leaf()) {
        take(range);
        continue;
      }
      if (!points_only) {
        take(NumberRange::Of(cell.id()));
      }
      ForEachChild(cell, add);
    }
  }

 protected:
  struct Asked {
    bool operator==(const Asked&) const = default;

    Box box;
    double reach;
    Extent extent;
    StoredCells::Space space;
    bool on_globe;
  };

  CellSearch(const Asked& asked, std::vector<Mark> marks)
    : _asked{asked}, _marks{std::move(marks)} {}

  static ptr Begin(std::unique_ptr<CellSearch> search,
                   std::span<const S2CellId> bounds);

 private:
  static constexpr uint64_t kMostDoubtful = 128;
  static constexpr uint64_t kParts = 32;
  static constexpr size_t kMostSplits = 1024;

  template<typename OnChild>
  static void ForEachChild(S2CellId cell, OnChild&& on_child) {
    for (auto child = cell.child_begin(); child != cell.child_end();
         child = child.next()) {
      on_child(child);
    }
  }

  static void AddLarger(S2CellId cell, std::vector<FoundCells>& found) {
    for (int level = 0; level != cell.level(); ++level) {
      found.push_back({NumberRange::Of(cell.parent(level).id())});
    }
  }

  static void Merge(std::vector<FoundCells>& found, uint64_t least_inside);

  Asked _asked;
  std::vector<Mark> _marks;
  std::vector<S2CellId> _first;
};

}  // namespace irs::geo
