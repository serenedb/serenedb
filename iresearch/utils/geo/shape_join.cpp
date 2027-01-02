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

#include "iresearch/utils/geo/shape_join.hpp"

#include <absl/base/optimization.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_order.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/join_entries.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/nearest_probe.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::geo {
namespace {

using join::Column;
using join::Entries;
using join::EntryBlock;
using join::KeptRows;
using join::OnGlobe;
using join::OnPlane;
using join::PreparedShapes;
using join::ShapeBoxes;
using join::ShapeReader;

constexpr auto kInfinity = std::numeric_limits<double>::infinity();

template<typename Space>
class CollectorOf final : public ShapeJoin::Collector {
 public:
  using Block = EntryBlock<Space>;

  CollectorOf(const Space& space, duckdb::Allocator& allocator, double reach,
              size_t shape_offset, KeptRows kept)
    : _space{space},
      _allocator{allocator},
      _reach{reach},
      _shape_offset{shape_offset},
      _kept{kept} {}

  std::span<const uint32_t> Read(const duckdb::Vector& shapes,
                                 duckdb::idx_t count,
                                 const double* distances) final {
    const ShapeJoin::Probed probed{shapes, count, distances};
    _found.Read(_space, probed, count, _reach, _kept);
    _distances = distances;
    return _found.Rows();
  }

  bool KnowsShapes() const noexcept final { return _found.Points() != nullptr; }

  void Add(const ShapeJoin::Row* rows_read, bool with_shapes) final {
    const auto* const points = _found.Points();
    SDB_ASSERT(with_shapes || points);
    _only_points &= points != nullptr;
    _all_with_shapes &= with_shapes;
    _has_distances |= _distances != nullptr;
    const auto found = _found.Rows();
    for (size_t at = 0; at != found.size();) {
      auto& block = Room(found.size() - at);
      const auto size =
        std::min(found.size() - at, block.capacity - block.size);
      const auto rows = found.subspan(at, size);
      const auto add = [&](auto& column, const auto& values) {
        auto* to = column.Data() + block.size;
        for (const auto row : rows) {
          *to++ = values[row];
        }
      };
      add(block.boxes, _found.Boxes());
      std::copy_n(rows_read + at, size, block.rows.Data() + block.size);
      if (_distances) {
        add(block.distances, _distances);
      }
      if constexpr (kHasOwnPlaces) {
        if (points) {
          MakeIfMissing(block.places, block.capacity);
          add(block.places, _found.Places());
        }
      }
      if (points && (!kHasOwnPlaces || !with_shapes)) {
        MakeIfMissing(block.points, block.capacity);
        add(block.points, points);
      }
      block.size += size;
      at += size;
    }
    for (size_t at = 0; !points && at != found.size(); ++at) {
      _largest = std::max(
        _largest, duckdb::Load<duckdb::string_t>(rows_read[at] + _shape_offset)
                    .GetSize());
    }
    for (const auto row : found) {
      _has_boundless |= !_found.Boxes()[row].IsFinite();
    }
  }

  std::span<const Block> Blocks() const noexcept { return _blocks; }
  bool HasOnlyPoints() const noexcept { return _only_points; }
  bool AllWithShapes() const noexcept { return _all_with_shapes; }
  bool HasDistances() const noexcept { return _has_distances; }
  bool HasBoundless() const noexcept { return _has_boundless; }
  size_t LargestShape() const noexcept { return _largest; }

 private:
  static constexpr bool kHasOwnPlaces =
    !std::is_same_v<typename Space::Place, Point>;

  template<typename T>
  void MakeIfMissing(Column<T>& column, size_t capacity) {
    if (!column.Data()) {
      column = {_allocator, capacity};
    }
  }

  Block& Room(size_t entries) {
    constexpr size_t kMostEntries = size_t{1} << 16;
    if (_blocks.empty() || _blocks.back().size == _blocks.back().capacity) {
      const auto capacity =
        _blocks.empty()
          ? entries
          : std::max(entries,
                     std::min(2 * _blocks.back().capacity, kMostEntries));
      _blocks.emplace_back(_allocator, capacity, _distances != nullptr);
    }
    return _blocks.back();
  }

  const Space& _space;
  duckdb::Allocator& _allocator;
  std::vector<Block> _blocks;
  const double* _distances = nullptr;
  double _reach;
  size_t _shape_offset;
  size_t _largest = 0;
  KeptRows _kept;
  bool _only_points = true;
  bool _all_with_shapes = true;
  bool _has_distances = false;
  bool _has_boundless = false;
  ShapeBoxes<Space> _found;
};

template<typename Space, typename Shape>
class CheckerOf : public ShapeJoin::Checker,
                  protected ShapeReader<Space, Shape> {
 protected:
  using ShapeReader<Space, Shape>::_entries;

  explicit CheckerOf(const Entries<Space, Shape>& entries)
    : ShapeReader<Space, Shape>{entries} {}

  template<typename Holds>
  size_t KeepIf(std::span<ShapePair> pairs, bool one_per_row,
                Holds&& holds) const {
    return KeepIf(pairs, one_per_row, holds,
                  [](const Shape&, const ShapePair&) {});
  }

  template<typename Holds, typename OnPrepared>
  size_t KeepIf(std::span<ShapePair> pairs, bool one_per_row, Holds&& holds,
                OnPrepared&& on_prepared) const {
    const bool reads_shapes = !_entries.are_points;
    size_t kept = 0;
    for (size_t at = 0; at != pairs.size(); ++at) {
      if (reads_shapes) {
        PrefetchShapes(pairs.subspan(at), on_prepared);
      }
      const auto pair = pairs[at];
      if (one_per_row && kept != 0 && pairs[kept - 1].row == pair.row) {
        continue;
      }
      const bool keep = holds(pair);
      pairs[kept] = pair;
      kept += keep;
    }
    return kept;
  }

  double DistanceOf(const ShapeJoin::Probed& probed,
                    const ShapePair& pair) const noexcept {
    if (!probed.distances && !_entries.have_distances) {
      return _entries.rule.distance;
    }
    return (probed.distances ? probed.distances[pair.row] : 0) +
           (_entries.have_distances ? _entries.distances.Data()[pair.entry]
                                    : 0);
  }

 private:
  template<typename OnPrepared>
  void PrefetchShapes(std::span<const ShapePair> pairs,
                      OnPrepared&& on_prepared) const {
    constexpr size_t kRowsAhead = 12;
    constexpr size_t kShapesAhead = 4;
    constexpr size_t kMostBytes = 32 * ABSL_CACHELINE_SIZE;
    const auto prepared = [&](const ShapePair& pair) {
      return _entries.prepared ? _entries.prepared->Peek(pair.entry) : nullptr;
    };
    if (pairs.size() > kRowsAhead) {
      const auto& pair = pairs[kRowsAhead];
      if (const auto* const shape = prepared(pair)) {
        on_prepared(*shape, pair);
      } else {
        __builtin_prefetch(_entries.rows.Data()[pair.entry] +
                           _entries.shape_offset);
      }
    }
    if (pairs.size() > kShapesAhead && !prepared(pairs[kShapesAhead])) {
      const auto blob = _entries.StoredBlob(pairs[kShapesAhead].entry);
      const auto bytes = std::min<size_t>(blob.GetSize(), kMostBytes);
      for (size_t at = 0; at < bytes; at += ABSL_CACHELINE_SIZE) {
        __builtin_prefetch(blob.GetData() + at);
      }
    }
  }
};

class RelationChecker final : public CheckerOf<OnPlane, RelateShape> {
 public:
  explicit RelationChecker(const Entries<OnPlane, RelateShape>& entries)
    : CheckerOf{entries},
      _point_in_row{*entries.rule.relation},
      _point_in_entry{Mirrored(*entries.rule.relation)} {}

  size_t Keep(const ShapeJoin::Probed& probed, std::span<ShapePair> pairs,
              bool one_per_row) final {
    const auto holds = [&](const ShapePair& pair) {
      return _relate.Holds(*_entries.rule.relation,
                           ShapeOfRow(probed, pair.row),
                           ShapeOfEntry(pair.entry));
    };
    const auto* const points =
      _entries.are_points ? _entries.Places() : nullptr;
    if (!probed.points.IsReadable()) {
      if (!points || !_point_in_row.Decide()) {
        return KeepIf(pairs, one_per_row, holds);
      }
      return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
        const auto& area = ShapeOfRow(probed, pair.row);
        return IsArea(area)
                 ? _point_in_row.Hold(area.Shape().Locate(points[pair.entry]))
                 : holds(pair);
      });
    }
    if (points) {
      const auto& same =
        _point_in_row.Decide() ? _point_in_row : _point_in_entry;
      return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
        const auto point = probed.points.At(pair.row);
        const auto& other = points[pair.entry];
        return same.Decide() && point.IsFinite() && other.IsFinite()
                 ? same.Hold(point == other ? Location::Interior
                                            : Location::Exterior)
                 : holds(pair);
      });
    }
    if (!_point_in_entry.Decide()) {
      return KeepIf(pairs, one_per_row, holds);
    }
    return KeepIf(
      pairs, one_per_row,
      [&](const ShapePair& pair) {
        const auto found = Locate(pair.entry, probed.points.At(pair.row));
        return found ? _point_in_entry.Hold(*found) : holds(pair);
      },
      [&](const RelateShape& area, const ShapePair& pair) {
        if (const auto* const stripes = area.Shape().PreparedStripes()) {
          stripes->Prefetch(probed.points.At(pair.row));
        }
      });
  }

 private:
  std::optional<Location> Locate(uint32_t entry, const Point& point) {
    constexpr uint8_t kFewUses = 16;
    if (const auto* const area = PreparedEntry(entry, kFewUses)) {
      return IsArea(*area) ? std::optional{area->Shape().Locate(point)}
                           : std::nullopt;
    }
    PointInArea area{point, _entries.tree->Bounds().IsFinite()};
    const auto blob = BlobOf(entry);
    BlobStream{blob, area}.Read();
    return area.Found();
  }

  static bool IsArea(const RelateShape& shape) noexcept {
    return shape.Has(2) && !shape.Has(1) && !shape.Has(0);
  }

  PointPlaces _point_in_row;
  PointPlaces _point_in_entry;
  Relate _relate;
};

class DistanceChecker final : public CheckerOf<OnPlane, PlaneShape> {
 public:
  explicit DistanceChecker(const Entries<OnPlane, PlaneShape>& entries)
    : CheckerOf{entries} {}

  size_t Keep(const ShapeJoin::Probed& probed, std::span<ShapePair> pairs,
              bool one_per_row) final {
    const auto limit_of = [&](const ShapePair& pair) {
      const auto limit = DistanceOf(probed, pair);
      if (limit < 0) [[unlikely]] {
        ThrowNegativeDistance();
      }
      return limit;
    };
    if (_entries.are_points && probed.points.IsReadable()) {
      const auto* const points = _entries.Places();
      return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
        const auto gap =
          GapBetween(probed.points.At(pair.row), points[pair.entry]);
        return gap < kInfinity && gap <= limit_of(pair);
      });
    }
    const auto holds = [&](const ShapePair& pair, double limit) {
      return _distance.Within(ShapeOfRow(probed, pair.row),
                              ShapeOfEntry(pair.entry), limit);
    };
    if (probed.points.IsReadable()) {
      return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
        const auto point = probed.points.At(pair.row);
        const auto limit = limit_of(pair);
        const auto near =
          point.IsFinite() ? IsNear(point, pair.entry, limit) : std::nullopt;
        return near ? *near : holds(pair, limit);
      });
    }
    return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
      return holds(pair, limit_of(pair));
    });
  }

 private:
  std::optional<bool> IsNear(const Point& point, uint32_t entry, double limit) {
    constexpr uint8_t kFewUses = 2;
    DistanceToPoint found{point, limit, limit};
    if (const auto* const shape = PreparedEntry(entry, kFewUses)) {
      found.ReadPrepared(*shape, _edges);
    } else {
      GeometryRow{BlobOf(entry)}.Read(found);
    }
    const auto distance = found.Found();
    return distance ? std::optional{*distance <= limit} : std::nullopt;
  }

  PlaneDistance _distance;
  NearestEdge _edges;
};

class GlobeChecker final : public CheckerOf<OnGlobe, GlobeShape> {
 public:
  explicit GlobeChecker(const Entries<OnGlobe, GlobeShape>& entries)
    : CheckerOf{entries},
      _globe{*entries.rule.globe},
      _reach{_globe,
             entries.rule.relation ? Globe::kTouching : entries.rule.distance,
             !entries.rule.relation && entries.rule.use_spheroid} {}

  size_t Keep(const ShapeJoin::Probed& probed, std::span<ShapePair> pairs,
              bool one_per_row) final {
    using enum Relation;
    const auto& relation = _entries.rule.relation;
    const bool one_limit = !probed.distances && !_entries.have_distances;
    const auto holds = [&](const ShapePair& pair) {
      const auto& row = ShapeOfRow(probed, pair.row);
      const auto& entry = ShapeOfEntry(pair.entry);
      if (!relation || *relation == Intersects) {
        return _distance.Within(_globe, row, entry, _reach);
      }
      return *relation == Covers ? _distance.Covers(_globe, row, entry)
                                 : _distance.Covers(_globe, entry, row);
    };
    const auto* const rows = probed.on_globe;
    const auto* const entries =
      _entries.are_points ? _entries.Places() : nullptr;
    return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
      if (!one_limit) {
        _reach = {_globe, DistanceOf(probed, pair), _reach.use_spheroid};
      }
      if (!(_reach.distance >= 0)) {
        return false;
      }
      const auto decided = [&] -> std::optional<bool> {
        if (rows && entries) {
          return _reach.Holds(rows[pair.row], entries[pair.entry]);
        }
        if (rows && relation != Covers) {
          return _distance.IsNear(ShapeOfEntry(pair.entry), rows[pair.row],
                                  _reach);
        }
        if (entries && relation != CoveredBy) {
          return _distance.IsNear(ShapeOfRow(probed, pair.row),
                                  entries[pair.entry], _reach);
        }
        return std::nullopt;
      }();
      return decided ? *decided : holds(pair);
    });
  }

 private:
  Globe _globe;
  GlobeDistance _distance;
  GlobeReach _reach;
};

template<typename Space, typename Shape>
class ProbeOf final : public ShapeJoin::Probe {
 public:
  ProbeOf(const Entries<Space, Shape>& entries, KeptRows kept)
    : _entries{entries}, _kept{kept} {}

  const ShapeJoin::Probed& Begin(const duckdb::Vector& shapes,
                                 duckdb::idx_t count,
                                 const double* distances) final {
    auto& probed = _probed.emplace(shapes, count, distances);
    probed.batch = ++_batches;
    if (!_entries.tree) {
      return probed;
    }
    _boxes.Read(_entries.space, probed, count, /*reach=*/0, _kept);
    if constexpr (std::is_same_v<Space, OnGlobe>) {
      probed.on_globe = _boxes.Places();
    }
    _walk.Begin(*_entries.tree, _boxes.Boxes(), _boxes.Rows());
    return probed;
  }

  size_t Next(std::span<ShapePair> pairs, const bool* skipped) final {
    if (!_entries.tree) {
      return 0;
    }
    if (!skipped) {
      return _walk.Next(pairs, [](uint32_t) { return false; });
    }
    return _walk.Next(pairs, [&](uint32_t row) { return skipped[row]; });
  }

 private:
  const Entries<Space, Shape>& _entries;
  uint64_t _batches = 0;
  std::optional<ShapeJoin::Probed> _probed;
  BoxWalk<Space::kAxes> _walk;
  KeptRows _kept;
  ShapeBoxes<Space> _boxes;
};

template<typename Space, typename Shape, typename OwnChecker>
class JoinOf final : public ShapeJoin {
 public:
  JoinOf(const ShapeRule& rule, size_t shape_offset)
    : _entries{
        .rule = rule, .space = Space{rule}, .shape_offset = shape_offset} {}

  std::unique_ptr<Collector> StartCollecting(
    duckdb::Allocator& allocator) const final {
    const auto& rule = _entries.rule;
    const auto touching = rule.globe ? 2 * Globe::kTouching : 0;
    const auto reach =
      rule.nearest != 0
        ? 0
        : _entries.space.ReachOf(rule.relation ? touching : rule.distance);
    return std::make_unique<CollectorOf<Space>>(
      _entries.space, allocator, reach, _entries.shape_offset, Kept());
  }

  void Finish(std::span<const std::unique_ptr<Collector>> collectors,
              duckdb::Allocator& allocator, Parallel parallel) final {
    std::vector<const EntryBlock<Space>*> blocks;
    std::vector<const FloatBox<Space::kAxes>*> boxes;
    std::vector<size_t> starts;
    size_t count = 0;
    size_t largest = 0;
    bool all_with_shapes = true;
    bool has_boundless = false;
    _entries.are_points = true;
    for (const auto& collector : collectors) {
      const auto& own = utils::downCast<CollectorOf<Space>>(*collector);
      for (const auto& block : own.Blocks()) {
        blocks.push_back(&block);
        boxes.push_back(block.boxes.Data());
        starts.push_back(count);
        count += block.size;
      }
      largest = std::max(largest, own.LargestShape());
      all_with_shapes &= own.AllWithShapes();
      has_boundless |= own.HasBoundless();
      _entries.are_points &= own.HasOnlyPoints();
      _entries.have_distances |= own.HasDistances();
    }
    if (count == 0) {
      return;
    }
    if (count > std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        ERR_MSG("The smaller side of a spatial join has ", count,
                " shapes, the most is ", std::numeric_limits<uint32_t>::max()));
    }
    Column<BoxPlace> order{allocator, count};
    const std::span places{order.Data(), count};
    parallel(blocks.size(), [&](size_t block) {
      for (size_t at = 0; at != blocks[block]->size; ++at) {
        auto& place = places[starts[block] + at];
        place.block = static_cast<uint32_t>(block);
        place.at = static_cast<uint32_t>(at);
      }
    });
    OrderByPlace(places, BoxBlocks<Space::kAxes>{boxes}, allocator, parallel);
    constexpr bool kHasOwnPlaces =
      !std::is_same_v<typename Space::Place, Point>;
    _entries.count = static_cast<uint32_t>(count);
    _entries.rows = {allocator, count};
    if (!all_with_shapes || (!kHasOwnPlaces && _entries.are_points)) {
      _entries.points = {allocator, count};
    }
    if (kHasOwnPlaces && _entries.are_points) {
      _entries.places = {allocator, count};
    }
    if (_entries.have_distances) {
      _entries.distances = {allocator, count};
    }
    const auto take = [&, blocks = blocks.data(), places = places.data(),
                       rows = _entries.rows.Data()](uint32_t entry) {
      const auto [_, block, at] = places[entry];
      const auto& from = *blocks[block];
      rows[entry] = from.rows.Data()[at];
      const auto take_own = [&](auto& to, const auto& own) {
        if (to.Data() && own.Data()) {
          to.Data()[entry] = own.Data()[at];
        }
      };
      take_own(_entries.points, from.points);
      take_own(_entries.places, from.places);
      take_own(_entries.distances, from.distances);
      return from.boxes.Data()[at];
    };
    _entries.tree.emplace(_entries.count, take, allocator, parallel);
    const bool finds_nearest = _entries.rule.nearest != 0;
    if ((_entries.rule.decides || finds_nearest) &&
        largest >= PreparedShapes<Shape>::kLeastBytes) {
      SDB_ASSERT(allocator.Budget());
      _entries.prepared = std::make_unique<PreparedShapes<Shape>>(
        _entries.count, allocator);
    }
    if (finds_nearest && has_boundless) {
      constexpr size_t kAtOnce = size_t{1} << 16;
      std::vector<std::vector<uint32_t>> found((count - 1) / kAtOnce + 1);
      ForEachRange(parallel, count, kAtOnce, [&](size_t begin, size_t end) {
        for (auto entry = begin; entry != end; ++entry) {
          if (!_entries.tree->BoxOf(static_cast<uint32_t>(entry)).IsFinite()) {
            found[begin / kAtOnce].push_back(static_cast<uint32_t>(entry));
          }
        }
      });
      for (const auto& part : found) {
        _entries.without_place.append_range(part);
      }
    }
  }

  std::unique_ptr<Probe> StartProbing() const final {
    if constexpr (!std::is_same_v<Shape, RelateShape>) {
      if (_entries.rule.nearest != 0) {
        return std::make_unique<join::NearestProbe<Space, Shape>>(_entries);
      }
    }
    return std::make_unique<ProbeOf<Space, Shape>>(_entries, Kept());
  }

  std::unique_ptr<Checker> StartChecking() const final {
    return _entries.rule.decides ? std::make_unique<OwnChecker>(_entries)
                                 : nullptr;
  }

  Row RowOf(uint32_t entry) const noexcept final {
    return _entries.rows.Data()[entry];
  }
  std::optional<FloatBox<2>> Bounds() const noexcept final {
    if constexpr (Space::kAxes == 2) {
      if (_entries.tree && Kept().empty == EmptyShapes::MatchNothing) {
        return _entries.tree->Bounds();
      }
    }
    return std::nullopt;
  }

 private:
  KeptRows Kept() const noexcept {
    return _entries.rule.nearest != 0
             ? KeptRows::All()
             : KeptRows{.empty = _entries.rule.empty_shapes, .nulls = false};
  }

  Entries<Space, Shape> _entries;
};

}  // namespace

std::unique_ptr<ShapeJoin> ShapeJoin::Of(const ShapeRule& rule,
                                         size_t shape_offset) {
  if (rule.globe) {
    return std::make_unique<JoinOf<OnGlobe, GlobeShape, GlobeChecker>>(
      rule, shape_offset);
  }
  if (rule.relation) {
    return std::make_unique<JoinOf<OnPlane, RelateShape, RelationChecker>>(
      rule, shape_offset);
  }
  return std::make_unique<JoinOf<OnPlane, PlaneShape, DistanceChecker>>(
    rule, shape_offset);
}

}  // namespace irs::geo
