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

#include <absl/base/optimization.h>
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/geo/globe_box.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/shape_join.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace irs::geo::join {

using duckdb::string_t;

class OnPlane {
 public:
  using Place = Point;

  static constexpr size_t kAxes = 2;

  explicit OnPlane(const ShapeRule&) {}

  static double ReachOf(double distance) noexcept {
    constexpr double kRounding = 1 + 1e-15;
    return distance < 0 ? std::numeric_limits<double>::infinity()
                        : distance * kRounding;
  }

  static double GapOf(double distance) noexcept {
    return Widened(distance * distance);
  }
  static double Widened(double gap) noexcept {
    constexpr double kRounding = 1 + 1e-12;
    return gap * kRounding;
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

  double ReachOf(double distance) const { return std::sqrt(GapOf(distance)); }

  double GapOf(double distance) const {
    return _globe.ReachOf(std::max(distance, 0.0), _use_spheroid).length2();
  }
  double Widened(double gap) const {
    return _globe.WidestGap(gap, _use_spheroid);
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

struct KeptRows {
  static constexpr KeptRows All() noexcept {
    return {.empty = EmptyShapes::MatchEachOther, .nulls = true};
  }

  EmptyShapes empty;
  bool nulls;
};

template<typename Space>
class ShapeBoxes {
 public:
  using Box = FloatBox<Space::kAxes>;
  using Place = typename Space::Place;

  void Read(const Space& space, const ShapeJoin::Probed& probed,
            duckdb::idx_t count, double reach, KeptRows kept) {
    const bool keeps_empty = kept.empty != EmptyShapes::MatchNothing;
    const auto box_of_empty = kept.empty == EmptyShapes::MatchAnything
                                ? Box::Everything()
                                : Box::Nowhere();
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
        if (kept.nulls) {
          add(row, Box::Nowhere());
        }
        continue;
      }
      const auto point = points.At(row);
      if (!PointColumn::IsEmpty(point)) {
        _places[row] = space.PlaceOf(point);
        add(row, space.BoxOf(_places[row]));
      } else if (keeps_empty) {
        add(row, box_of_empty);
      }
    }
    for (duckdb::idx_t row = 0; !_has_places && row != count; ++row) {
      if (!probed.shapes.IsValid(row)) {
        if (kept.nulls) {
          add(row, Box::Nowhere());
        }
        continue;
      }
      if (const auto box = space.BoxOf(GeometryRow{probed.shapes, row})) {
        add(row, *box);
      } else if (keeps_empty) {
        add(row, box_of_empty);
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

template<typename Shape>
class PreparedShapes {
 public:
  static constexpr size_t kLeastBytes = 1024;

  PreparedShapes(uint32_t entries, duckdb::SharedBudget& budget)
    : _shapes{std::make_unique<std::atomic<const Shape*>[]>(entries)},
      _uses{std::make_unique<std::atomic<uint8_t>[]>(entries)},
      _budget{budget} {}

  PreparedShapes(const PreparedShapes&) = delete;
  PreparedShapes& operator=(const PreparedShapes&) = delete;

  ~PreparedShapes() { _budget.Free(_charged.load(std::memory_order_relaxed)); }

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
    constexpr size_t kBytesPerByte = 6;
    constexpr size_t kPartOfMemory = 4;
    const auto bytes = kBytesPerByte * blob_bytes;
    if (_charged.load(std::memory_order_relaxed) + bytes >
          _budget.Limit() / kPartOfMemory ||
        _budget.TryCharge(bytes)) {
      return false;
    }
    _charged.fetch_add(bytes, std::memory_order_relaxed);
    return true;
  }

  std::unique_ptr<std::atomic<const Shape*>[]> _shapes;
  std::unique_ptr<std::atomic<uint8_t>[]> _uses;
  duckdb::SharedBudget& _budget;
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
  std::vector<uint32_t> without_place;
  uint32_t count = 0;
  bool have_distances = false;
  bool are_points = false;
};

template<typename Space, typename Shape>
class ShapeReader {
 public:
  explicit ShapeReader(const Entries<Space, Shape>& entries)
    : _entries{entries} {}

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

 protected:
  const Entries<Space, Shape>& _entries;

 private:
  Shape _shape_of_row;
  Shape _shape_of_entry;
  uint64_t _batch = 0;
  uint32_t _row = 0;
  uint32_t _entry = std::numeric_limits<uint32_t>::max();
};

}  // namespace irs::geo::join
