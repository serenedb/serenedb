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
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_order.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/globe_box.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::geo {
namespace {

using duckdb::string_t;

constexpr auto kInfinity = std::numeric_limits<double>::infinity();

class OnPlane {
 public:
  using Place = Point;

  static constexpr size_t kAxes = 2;

  explicit OnPlane(const ShapeRule&) {}

  static double ReachOf(double distance) noexcept {
    constexpr double kRounding = 1 + 1e-15;
    return distance < 0 ? kInfinity : distance * kRounding;
  }

  static const Place& PlaceOf(const Point& point) noexcept { return point; }

  static FloatBox<2> BoxOf(const Place& place) noexcept {
    return Rounded({place.x, place.x, std::isnan(place.x)},
                   {place.y, place.y, std::isnan(place.y)});
  }

  static std::optional<FloatBox<2>> BoxOf(const GeometryRow& row) {
    const auto found = RangesOf<2>(row);
    return found.empty
             ? std::nullopt
             : std::optional{Rounded(found.ranges[0], found.ranges[1])};
  }

 private:
  static FloatBox<2> Rounded(const Range& xs, const Range& ys) noexcept {
    auto box = FloatBox<2>::Everything();
    if (!xs.nan) {
      box.low[0] = RoundedDown(xs.min);
      box.high[0] = RoundedUp(xs.max);
    }
    if (!ys.nan) {
      box.low[1] = RoundedDown(ys.min);
      box.high[1] = RoundedUp(ys.max);
    }
    return box;
  }
};

class OnGlobe {
 public:
  using Place = S2Point;

  static constexpr size_t kAxes = 3;

  explicit OnGlobe(const ShapeRule& rule)
    : _globe{*rule.globe}, _use_spheroid{rule.use_spheroid} {}

  double ReachOf(double distance) const {
    return std::sqrt(
      _globe.ReachOf(std::max(distance, 0.0), _use_spheroid).length2());
  }

  static Place PlaceOf(const Point& degrees) { return PointAt(degrees); }

  static FloatBox<3> BoxOf(const Place& place) noexcept {
    return BoxInSpace(place);
  }

  static std::optional<FloatBox<3>> BoxOf(const GeometryRow& row) {
    SphereBox found;
    row.Read(found);
    return found.VertexCount() == 0 ? std::nullopt
                                    : std::optional{BoxInSpace(found.Extent())};
  }

 private:
  Globe _globe;
  bool _use_spheroid;
};

template<typename Space>
class ShapeBoxes {
 public:
  using Box = FloatBox<Space::kAxes>;
  using Place = typename Space::Place;

  void Read(const Space& space, const ShapeJoin::Probed& probed,
            duckdb::idx_t count, double reach, bool keeps_empty) {
    _count = 0;
    const auto* const distances = probed.distances;
    const auto add = [&](duckdb::idx_t row, Box box) {
      auto grows_by = reach;
      if (distances) {
        if (std::isnan(distances[row])) {
          return;
        }
        grows_by += space.ReachOf(distances[row]);
      }
      _boxes[row] = grows_by > 0 ? box.Grown(grows_by) : box;
      _rows[_count++] = static_cast<uint32_t>(row);
    };
    const auto& points = probed.points;
    _has_places = points.IsReadable();
    for (duckdb::idx_t row = 0; _has_places && row != count; ++row) {
      if (!points.IsValid(row)) {
        continue;
      }
      const auto point = points.At(row);
      const bool empty = PointColumn::IsEmpty(point);
      if (!empty || keeps_empty) {
        _places[row] = space.PlaceOf(point);
        add(row, empty ? Box::Nowhere() : space.BoxOf(_places[row]));
      }
    }
    for (duckdb::idx_t row = 0; !_has_places && row != count; ++row) {
      if (!probed.shapes.IsValid(row)) {
        continue;
      }
      if (const auto box = space.BoxOf(GeometryRow{probed.shapes, row})) {
        add(row, *box);
      } else if (keeps_empty) {
        add(row, Box::Nowhere());
      }
    }
  }

  std::span<const uint32_t> Rows() const noexcept {
    return std::span{_rows}.first(_count);
  }
  const Box* Boxes() const noexcept { return _boxes.data(); }
  const Place* Places() const noexcept {
    return _has_places ? _places.data() : nullptr;
  }

 private:
  std::array<Box, STANDARD_VECTOR_SIZE> _boxes;
  std::array<Place, STANDARD_VECTOR_SIZE> _places;
  std::array<uint32_t, STANDARD_VECTOR_SIZE> _rows;
  size_t _count = 0;
  bool _has_places = false;
};

template<typename T>
class Column {
 public:
  Column() = default;
  Column(duckdb::Allocator& allocator, size_t size)
    : _memory{allocator.Allocate(size * sizeof(T))} {}

  T* Data() noexcept { return reinterpret_cast<T*>(_memory.get()); }
  const T* Data() const noexcept {
    return reinterpret_cast<const T*>(_memory.get());
  }

 private:
  duckdb::AllocatedData _memory;
};

template<typename Space>
struct Entry {
  FloatBox<Space::kAxes> box;
  ShapeJoin::Row row;
  double distance;
  typename Space::Place place;
};

template<typename Space>
class CollectorOf final : public ShapeJoin::Collector {
 public:
  struct Block {
    Column<Entry<Space>> entries;
    size_t size;
    size_t capacity;
  };

  CollectorOf(const Space& space, duckdb::Allocator& allocator, double reach,
              size_t shape_offset, bool keeps_empty)
    : _space{space},
      _allocator{allocator},
      _reach{reach},
      _shape_offset{shape_offset},
      _keeps_empty{keeps_empty} {}

  std::span<const uint32_t> Read(const duckdb::Vector& shapes,
                                 duckdb::idx_t count,
                                 const double* distances) final {
    const ShapeJoin::Probed probed{shapes, count, distances};
    _found.Read(_space, probed, count, _reach, _keeps_empty);
    _distances = distances;
    return _found.Rows();
  }

  void Add(const ShapeJoin::Row* rows_read) final {
    const auto* const distances = _distances;
    const auto* const boxes = _found.Boxes();
    const auto* const places = _found.Places();
    _only_points &= places != nullptr;
    _has_distances |= distances != nullptr;
    const auto found = _found.Rows();
    for (size_t at = 0; at != found.size();) {
      auto& block = Room(found.size() - at);
      auto* entry = block.entries.Data() + block.size;
      const auto size =
        std::min(found.size() - at, block.capacity - block.size);
      for (const auto row : found.subspan(at, size)) {
        entry->box = boxes[row];
        entry->row = *rows_read;
        if (distances) {
          entry->distance = distances[row];
        }
        if (places) {
          entry->place = places[row];
        } else {
          _largest = std::max(
            _largest,
            duckdb::Load<string_t>(*rows_read + _shape_offset).GetSize());
        }
        ++rows_read;
        ++entry;
      }
      block.size += size;
      at += size;
    }
  }

  std::span<const Block> Blocks() const noexcept { return _blocks; }
  bool HasOnlyPoints() const noexcept { return _only_points; }
  bool HasDistances() const noexcept { return _has_distances; }
  size_t LargestShape() const noexcept { return _largest; }

 private:
  Block& Room(size_t entries) {
    constexpr size_t kMostEntries = size_t{1} << 16;
    if (_blocks.empty() || _blocks.back().size == _blocks.back().capacity) {
      const auto capacity =
        _blocks.empty()
          ? entries
          : std::max(entries,
                     std::min(2 * _blocks.back().capacity, kMostEntries));
      _blocks.push_back({{_allocator, capacity}, 0, capacity});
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
  bool _keeps_empty;
  bool _only_points = true;
  bool _has_distances = false;
  ShapeBoxes<Space> _found;
};

template<typename Shape>
class PreparedShapes {
 public:
  static constexpr size_t kLeastBytes = 1024;

  PreparedShapes(uint32_t entries, duckdb::SharedBudget* budget)
    : _shapes{std::make_unique<std::atomic<const Shape*>[]>(entries)},
      _uses{std::make_unique<std::atomic<uint8_t>[]>(entries)},
      _budget{budget} {}

  PreparedShapes(const PreparedShapes&) = delete;
  PreparedShapes& operator=(const PreparedShapes&) = delete;

  ~PreparedShapes() {
    if (_budget) {
      _budget->Free(_charged.load(std::memory_order_relaxed));
    }
  }

  const Shape* Peek(uint32_t entry) const noexcept {
    return _shapes[entry].load(std::memory_order_acquire);
  }

  const Shape* Find(uint32_t entry, const string_t& blob, uint8_t few_uses) {
    auto& uses = _uses[entry];
    if (const auto used = uses.load(std::memory_order_relaxed);
        used < few_uses) {
      uses.store(static_cast<uint8_t>(used + 1), std::memory_order_relaxed);
      return nullptr;
    }
    return _is_full.load(std::memory_order_relaxed) ? nullptr
                                                    : Prepare(entry, blob);
  }

 private:
  struct alignas(ABSL_CACHELINE_SIZE) Stripe {
    absl::Mutex mutex;
    std::vector<std::unique_ptr<const Shape>> shapes ABSL_GUARDED_BY(mutex);
  };

  const Shape* Prepare(uint32_t entry, const string_t& blob) {
    auto& stripe = _stripes[entry % _stripes.size()];
    absl::MutexLock preparing{stripe.mutex};
    auto& slot = _shapes[entry];
    if (const auto* const shape = slot.load(std::memory_order_relaxed)) {
      return shape;
    }
    if (!HasRoomFor(blob.GetSize())) {
      _is_full.store(true, std::memory_order_relaxed);
      return nullptr;
    }
    auto shape = std::make_unique<Shape>();
    shape->Read(GeometryRow{blob});
    shape->PrepareToShare();
    const auto* const shared =
      stripe.shapes.emplace_back(std::move(shape)).get();
    slot.store(shared, std::memory_order_release);
    return shared;
  }

  bool HasRoomFor(size_t blob_bytes) noexcept {
    if (!_budget) {
      return true;
    }
    constexpr size_t kBytesPerByte = 6;
    constexpr size_t kPartOfMemory = 4;
    const auto bytes = kBytesPerByte * blob_bytes;
    if (_charged.load(std::memory_order_relaxed) + bytes >
          _budget->Limit() / kPartOfMemory ||
        _budget->TryCharge(bytes)) {
      return false;
    }
    _charged.fetch_add(bytes, std::memory_order_relaxed);
    return true;
  }

  std::unique_ptr<std::atomic<const Shape*>[]> _shapes;
  std::unique_ptr<std::atomic<uint8_t>[]> _uses;
  duckdb::SharedBudget* _budget;
  std::atomic<size_t> _charged = 0;
  std::atomic<bool> _is_full = false;
  std::array<Stripe, 64> _stripes;
};

template<typename Space, typename Shape>
struct Entries {
  string_t BlobOf(uint32_t entry) const noexcept {
    return duckdb::Load<string_t>(rows.Data()[entry] + shape_offset);
  }

  ShapeRule rule;
  Space space;
  size_t shape_offset;
  std::optional<BoxTree<Space::kAxes>> tree;
  std::unique_ptr<PreparedShapes<Shape>> prepared;
  Column<ShapeJoin::Row> rows;
  Column<double> distances;
  Column<typename Space::Place> places;
  uint32_t count = 0;
  bool have_distances = false;
  bool are_points = false;
};

template<typename Space, typename Shape>
class CheckerOf : public ShapeJoin::Checker {
 protected:
  explicit CheckerOf(const Entries<Space, Shape>& entries)
    : _entries{entries} {}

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

  const Shape& ShapeOfRow(const ShapeJoin::Probed& probed, uint32_t row) {
    if (_batch != probed.batch || _row != row) {
      _shape_of_row.Read(GeometryRow{probed.shapes, row});
      _batch = probed.batch;
      _row = row;
    }
    return _shape_of_row;
  }

  const Shape* PreparedEntry(uint32_t entry, uint8_t few_uses) const {
    if (!_entries.prepared) {
      return nullptr;
    }
    if (const auto* const shape = _entries.prepared->Peek(entry)) {
      return shape;
    }
    const auto blob = _entries.BlobOf(entry);
    return blob.GetSize() >= PreparedShapes<Shape>::kLeastBytes
             ? _entries.prepared->Find(entry, blob, few_uses)
             : nullptr;
  }

  const Shape& ShapeOfEntry(uint32_t entry) {
    constexpr uint8_t kFewUses = 2;
    if (const auto* const shape = PreparedEntry(entry, kFewUses)) {
      return *shape;
    }
    if (_entry != entry) {
      _shape_of_entry.Read(GeometryRow{_entries.BlobOf(entry)});
      _entry = entry;
    }
    return _shape_of_entry;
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

  const Entries<Space, Shape>& _entries;

 private:
  template<typename OnPrepared>
  void PrefetchShapes(std::span<const ShapePair> pairs,
                      OnPrepared&& on_prepared) const {
    constexpr size_t kRowsAhead = 12;
    constexpr size_t kShapesAhead = 4;
    constexpr size_t kMostBytes = 8 * ABSL_CACHELINE_SIZE;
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
      const auto blob = _entries.BlobOf(pairs[kShapesAhead].entry);
      const auto bytes = std::min<size_t>(blob.GetSize(), kMostBytes);
      for (size_t at = 0; at < bytes; at += ABSL_CACHELINE_SIZE) {
        __builtin_prefetch(blob.GetData() + at);
      }
    }
  }

  Shape _shape_of_row;
  Shape _shape_of_entry;
  uint64_t _batch = 0;
  uint32_t _row = 0;
  uint32_t _entry = std::numeric_limits<uint32_t>::max();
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
      _entries.are_points ? _entries.places.Data() : nullptr;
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
  std::optional<Location> Locate(uint32_t entry, const Point& point) const {
    constexpr uint8_t kFewUses = 16;
    if (const auto* const area = PreparedEntry(entry, kFewUses)) {
      return IsArea(*area) ? std::optional{area->Shape().Locate(point)}
                           : std::nullopt;
    }
    PointInArea area{point, _entries.tree->Bounds().IsFinite()};
    BlobStream{_entries.BlobOf(entry), area}.Read();
    return area.Found();
  }

  static bool IsArea(const RelateShape& shape) noexcept {
    return shape.Has(2) && !shape.Has(1) && !shape.Has(0) &&
           !shape.Shape().HasNaN();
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
      const auto* const points = _entries.places.Data();
      return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
        const auto squared =
          SquaredGap(probed.points.At(pair.row), points[pair.entry]);
        return squared < kInfinity && std::sqrt(squared) <= limit_of(pair);
      });
    }
    return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
      return _distance.Within(ShapeOfRow(probed, pair.row),
                              ShapeOfEntry(pair.entry), limit_of(pair));
    });
  }

 private:
  PlaneDistance _distance;
};

class GlobeChecker final : public CheckerOf<OnGlobe, GlobeShape> {
 public:
  explicit GlobeChecker(const Entries<OnGlobe, GlobeShape>& entries)
    : CheckerOf{entries},
      _globe{*entries.rule.globe},
      _limit{entries.rule.relation ? Globe::kTouching : entries.rule.distance},
      _use_spheroid{!entries.rule.relation && entries.rule.use_spheroid},
      _reach{_globe, _limit, _use_spheroid} {}

  size_t Keep(const ShapeJoin::Probed& probed, std::span<ShapePair> pairs,
              bool one_per_row) final {
    using enum Relation;
    const auto& relation = _entries.rule.relation;
    const bool one_limit = !probed.distances && !_entries.have_distances;
    const auto holds = [&](const ShapePair& pair) {
      const auto& row = ShapeOfRow(probed, pair.row);
      const auto& entry = ShapeOfEntry(pair.entry);
      if (!relation || *relation == Intersects) {
        return _distance.Within(_globe, row, entry, _limit, _use_spheroid);
      }
      return *relation == Covers ? _distance.Covers(_globe, row, entry)
                                 : _distance.Covers(_globe, entry, row);
    };
    const auto* const rows = probed.on_globe;
    const auto* const entries =
      _entries.are_points ? _entries.places.Data() : nullptr;
    return KeepIf(pairs, one_per_row, [&](const ShapePair& pair) {
      if (!one_limit) {
        SetLimit(DistanceOf(probed, pair));
      }
      if (!(_limit >= 0)) {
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
  void SetLimit(double limit) {
    _limit = limit;
    _reach = {_globe, limit, _use_spheroid};
  }

  Globe _globe;
  GlobeDistance _distance;
  double _limit;
  bool _use_spheroid;
  GlobeReach _reach;
};

template<typename Space, typename Shape>
class ProbeOf final : public ShapeJoin::Probe {
 public:
  ProbeOf(const Entries<Space, Shape>& entries, bool keeps_empty)
    : _entries{entries}, _keeps_empty{keeps_empty} {}

  const ShapeJoin::Probed& Begin(const duckdb::Vector& shapes,
                                 duckdb::idx_t count,
                                 const double* distances) final {
    auto& probed = _probed.emplace(shapes, count, distances);
    probed.batch = ++_batches;
    if (!_entries.tree) {
      return probed;
    }
    _boxes.Read(_entries.space, probed, count, /*reach=*/0, _keeps_empty);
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
  bool _keeps_empty;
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
    return std::make_unique<CollectorOf<Space>>(
      _entries.space, allocator,
      _entries.space.ReachOf(rule.relation ? touching : rule.distance),
      _entries.shape_offset, KeepsEmpty());
  }

  void Finish(std::span<const std::unique_ptr<Collector>> collectors,
              duckdb::Allocator& allocator, Parallel parallel) final {
    using Block = typename CollectorOf<Space>::Block;
    std::vector<const Block*> blocks;
    std::vector<size_t> starts;
    size_t count = 0;
    size_t largest = 0;
    _entries.are_points = true;
    for (const auto& collector : collectors) {
      const auto& own = utils::downCast<CollectorOf<Space>>(*collector);
      for (const auto& block : own.Blocks()) {
        blocks.push_back(&block);
        starts.push_back(count);
        count += block.size;
      }
      largest = std::max(largest, own.LargestShape());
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
    Column<BoxPlace<Space::kAxes>> order{allocator, count};
    const std::span places{order.Data(), count};
    parallel(blocks.size(), [&](size_t at) {
      const auto* const own = blocks[at]->entries.Data();
      for (size_t entry = 0; entry != blocks[at]->size; ++entry) {
        places[starts[at] + entry].box = &own[entry].box;
      }
    });
    OrderByPlace(places, parallel);
    _entries.count = static_cast<uint32_t>(count);
    _entries.rows = {allocator, count};
    if (_entries.are_points) {
      _entries.places = {allocator, count};
    }
    if (_entries.have_distances) {
      _entries.distances = {allocator, count};
    }
    const auto take = [&, rows = _entries.rows.Data(),
                       points = _entries.places.Data(),
                       distances = _entries.distances.Data()](uint32_t at) {
      const auto& entry =
        *reinterpret_cast<const Entry<Space>*>(places[at].box);
      rows[at] = entry.row;
      if (points) {
        points[at] = entry.place;
      }
      if (distances) {
        distances[at] = entry.distance;
      }
      return entry.box;
    };
    _entries.tree.emplace(_entries.count, take, allocator, parallel);
    if (_entries.rule.decides &&
        largest >= PreparedShapes<Shape>::kLeastBytes) {
      _entries.prepared = std::make_unique<PreparedShapes<Shape>>(
        _entries.count, allocator.Budget());
    }
  }

  std::unique_ptr<Probe> StartProbing() const final {
    return std::make_unique<ProbeOf<Space, Shape>>(_entries, KeepsEmpty());
  }

  std::unique_ptr<Checker> StartChecking() const final {
    return _entries.rule.decides ? std::make_unique<OwnChecker>(_entries)
                                 : nullptr;
  }

  uint32_t Count() const noexcept final { return _entries.count; }
  Row RowOf(uint32_t entry) const noexcept final {
    return _entries.rows.Data()[entry];
  }
  std::optional<FloatBox<2>> Bounds() const noexcept final {
    if constexpr (Space::kAxes == 2) {
      if (_entries.tree && !KeepsEmpty()) {
        return _entries.tree->Bounds();
      }
    }
    return std::nullopt;
  }

 private:
  bool KeepsEmpty() const noexcept {
    return _entries.rule.relation == Relation::Equals;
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
