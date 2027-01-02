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
#include <absl/functional/function_ref.h>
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
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/point_column.hpp"

namespace irs::geo {

struct PlaneCells {
  static int ScaleOf(const Box& box) noexcept;
  static S2CellId At(int scale, const Point& point) noexcept;
  static Box BoxOf(S2CellId cell) noexcept;
};

Box Reaching(const Box& box, Extent extent) noexcept;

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

template<typename OnChild>
void ForEachChild(S2CellId cell, OnChild&& on_child) {
  for (auto child = cell.child_begin(); child != cell.child_end();
       child = child.next()) {
    on_child(child);
  }
}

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
    Apart = 5,
  };

  static constexpr uint64_t NumberOf(Mark mark) noexcept {
    constexpr uint64_t kUnusedFace = 7;
    return kUnusedFace << S2CellId::kPosBits | static_cast<uint64_t>(mark);
  }

  StoredCells(const GeoOptions& options, Space space) noexcept
    : _max_cells{options.max_cells}, _space{space} {}

  std::span<const uint64_t> Read(const GeometryRow& row);

  bool ReadPoints(const GeometryRows& rows, duckdb::idx_t count,
                  std::vector<uint64_t>& numbers) const;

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

struct SearchedRows {
  bool points_only;
  bool roughly = false;
  bool match_inside = false;
  double corners = 1;
  double share_to_check = 1;
  uint64_t least_inside = 0;
};

struct Effort {
  void Follow(const SearchedRows& rows) noexcept {
    decides_keys &= rows.points_only && rows.match_inside;
    if (decides_keys) {
      constexpr uint64_t kReadAtOnce = 64;
      rows_to_split = 2 * kReadAtOnce;
      fewest_rows = kReadAtOnce;
      return;
    }
    constexpr double kRows = 3000;
    constexpr uint64_t kLeast = 4;
    const auto worth = kRows / std::max(rows.corners * rows.corners, 1.0);
    if (worth < static_cast<double>(rows_to_split)) {
      rows_to_split = std::max(static_cast<uint64_t>(worth), kLeast);
      fewest_rows = std::min(fewest_rows, rows_to_split / kLeast);
      least_together = std::min(least_together, 2 * rows_to_split);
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
  bool joins_ends = false;
  bool decides_keys = false;
};

struct SearchReach {
  Globe globe;
  double distance;
  bool use_spheroid = true;
};

enum class CellPlace : uint8_t {
  Outside,
  Unsure,
  Inside,
};

class CellRegion {
 public:
  virtual ~CellRegion() = default;

  virtual CellPlace Locate(S2CellId cell) = 0;
  virtual void LocateKeys(std::span<const S2CellId> keys, CellPlace* places) {
    for (size_t at = 0; at != keys.size(); ++at) {
      places[at] = Locate(keys[at]);
    }
  }
  virtual double DistanceTo(S2CellId cell) = 0;
  virtual Effort WorthwhileEffort() const noexcept { return {}; }

  Effort EffortFor(const SearchedRows& rows) const noexcept {
    auto effort = WorthwhileEffort();
    effort.Follow(rows);
    return effort;
  }
};

class CellCover {
 public:
  using CountRows = absl::FunctionRef<uint64_t(const NumberRange&)>;

  static constexpr size_t kMostSplits = 1024;

  CellCover(const SearchedRows& rows, const Effort& effort) noexcept
    : _rows{rows}, _effort{effort} {}

  void AddLarger(S2CellId cell, int from_level);
  void Visit(S2CellId cell, CellRegion& region, CountRows count_rows);

  bool MayImprove() const noexcept {
    return !_unsure.empty() && _splits != _most_splits &&
           IsWorthIt(_unsure.front().rows);
  }
  uint64_t WorkLeft() const noexcept;
  double UnsureRows() const noexcept { return _unsure_rows; }
  const NumberRange& Reach() const noexcept { return _reach; }
  void Refine(CellRegion& region, CountRows count_rows,
              size_t until = kMostSplits);
  std::vector<CellCover> Divide(size_t parts) &&;
  std::vector<FoundCells> Take(bool by_key) &&;

 private:
  struct Unsure {
    static bool Fewer(const Unsure& l, const Unsure& r) noexcept {
      return l.rows < r.rows;
    }

    uint64_t rows;
    uint64_t held;
    S2CellId cell;
  };

  void Split(CellRegion& region, CountRows count_rows);
  bool KnowsEnough() const noexcept;
  bool IsWorthIt(uint64_t rows) const noexcept;
  double OfAll(uint64_t rows) const noexcept {
    return static_cast<double>(rows) * _stands_for;
  }

  SearchedRows _rows;
  Effort _effort;
  std::vector<FoundCells> _found;
  std::vector<Unsure> _unsure;
  NumberRange _reach{0, std::numeric_limits<uint64_t>::max()};
  double _inside_rows = 0;
  double _taken_rows = 0;
  double _unsure_rows = 0;
  double _stands_for = 1;
  size_t _larger = 0;
  size_t _splits = 0;
  size_t _most_splits = kMostSplits;
};

class CellSearch {
 public:
  using ptr = std::shared_ptr<const CellSearch>;
  using Mark = StoredCells::Mark;

  static ptr OnPlane(const GeometryRow& shape, Extent extent, double distance,
                     std::shared_ptr<const PlaneShape> prepared = nullptr);
  static ptr OnGlobe(const GeometryRow& shape, Extent extent,
                     const SearchReach& reach,
                     std::shared_ptr<const GlobeShape> prepared = nullptr);
  static ptr OnMapOfGlobe(const GeometryRow& shape, Extent extent,
                          const SearchReach& reach,
                          std::shared_ptr<const GlobeShape> prepared = nullptr);

  virtual ~CellSearch() = default;

  bool operator==(const CellSearch& other) const noexcept {
    return _asked == other._asked;
  }

  std::span<const Mark> Marks() const noexcept { return _marks; }
  bool ReadsLonLat() const noexcept {
    return _asked.on_globe && _asked.space == StoredCells::Space::Plane;
  }

  virtual std::unique_ptr<CellRegion> Open(bool points_only) const = 0;

  CellCover Cover(CellRegion& region, const SearchedRows& rows,
                  CellCover::CountRows count_rows) const;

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
  Asked _asked;
  std::vector<Mark> _marks;
  std::vector<S2CellId> _first;
};

}  // namespace irs::geo
