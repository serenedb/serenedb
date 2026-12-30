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
#include <s2/s2region_coverer.h>
#include <s2/s2region_term_indexer.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/search/terms/geo.hpp"
#include "iresearch/utils/geo/cell_coverer.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

struct GeoOptions {
  void Validate(std::string_view analyzer) const;
  CellOptions Cells(bool points_only) const;

  int32_t max_cells{8};
  int32_t min_level{4};
  int32_t max_level{23};
  int8_t level_mod{2};
  bool optimize_for_space{false};
};

struct PlaneCells {
  static int ScaleOf(const Box& box) noexcept;
  static S2CellId At(int scale, const Point& point) noexcept;
  static Box BoxOf(S2CellId cell) noexcept;
};

class StoredCells {
 public:
  enum class Kind : uint8_t {
    Nothing,
    Point,
    Cells,
    Anywhere,
  };

  static constexpr std::string_view kNothingTerm{"\x01", 1};
  static constexpr std::string_view kAnywhereTerm{"\x02", 1};
  static constexpr std::string_view kWideTerm{"\x03", 1};
  static constexpr std::string_view kNoShapeTerm{"\x04", 1};
  static constexpr std::string_view kAreaTerm{"\x05", 1};

  enum class Space : uint8_t {
    Plane,
    Globe,
  };

  StoredCells(const CellOptions& options, Space space);

  const CellOptions& Options() const noexcept { return _options; }

  Kind Read(const GeometryRow& row);

  template<typename OnTerm>
  void ForEachTerm(Kind kind, OnTerm&& on_term) const {
    switch (kind) {
      case Kind::Nothing:
        on_term(kNothingTerm);
        return;
      case Kind::Point:
        geo_terms::ForEachStoredTerm(_options, {}, _point, on_term);
        break;
      case Kind::Cells:
        geo_terms::ForEachStoredTerm(_options, _cells, _point, on_term);
        break;
      case Kind::Anywhere:
        on_term(kAnywhereTerm);
        return;
    }
    if (!_note.empty()) {
      on_term(_note);
    }
  }
  size_t MemoryUsage() const noexcept {
    return _cells.capacity() * sizeof(S2CellId);
  }

 private:
  Kind ReadOnPlane(const GeometryRow& row);
  Kind ReadOnGlobe(const GeometryRow& row);
  size_t MostCells() const noexcept;

  CellOptions _options;
  FaceCoverer _face;
  S2RegionCoverer _coverer;
  GlobeShape _shape;
  std::vector<S2CellId> _cells;
  S2CellId _point = S2CellId::None();
  Space _space;
  std::string_view _note;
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

class CellRegion {
 public:
  virtual ~CellRegion() = default;

  virtual bool MayMeet(S2CellId cell) = 0;
  virtual bool Covers(S2CellId cell) = 0;
  virtual double DistanceTo(S2CellId cell) = 0;
};

class CellSearch {
 public:
  using ptr = std::shared_ptr<const CellSearch>;

  static ptr OnPlane(const CellOptions& options, const GeometryRow& shape,
                     Extent extent, double distance);
  static ptr OnGlobe(const CellOptions& options, const GeometryRow& shape,
                     Extent extent, S1ChordAngle distance);
  static ptr OnMapOfGlobe(const CellOptions& options, const GeometryRow& shape,
                          Extent extent, S1ChordAngle distance);

  virtual ~CellSearch() = default;

  bool operator==(const CellSearch& other) const noexcept {
    return _asked == other._asked;
  }

  std::span<const std::string_view> Markers() const noexcept {
    return _markers;
  }

  template<typename Posting, typename Find, typename Take>
  void Walk(bool points_only, Find&& find, Take&& take) const {
    const auto region = Open(points_only);
    const auto take_covering = [&](S2CellId cell) {
      TakeCovering<Posting>(cell, points_only, find, take);
    };
    struct Unsure {
      Posting posting;
      S2CellId cell;
    };
    const auto fewer = [](const Unsure& l, const Unsure& r) {
      return l.posting.docs_count < r.posting.docs_count;
    };
    const bool covering_apart = _options.optimize_for_space();
    std::vector<Unsure> unsure;
    uint64_t sure_docs = 0;
    uint64_t unsure_docs = 0;
    const auto visit = [&](S2CellId cell) {
      const bool splits = cell.level() < _options.true_max_level();
      if (covering_apart && splits) {
        take_covering(cell);
      }
      const Posting* posting = find(TermOf(cell));
      if (!posting) {
        return;
      }
      if (!splits || posting->docs_count <= kFewDocs) {
        take(*posting);
      } else if (region->Covers(cell)) {
        sure_docs += posting->docs_count;
        take(*posting);
      } else {
        unsure_docs += posting->docs_count;
        unsure.push_back({*posting, cell});
        absl::c_push_heap(unsure, fewer);
      }
    };
    for (const auto cell : _first) {
      visit(cell);
    }
    for (size_t splits = 0; splits != kMostSplits && !unsure.empty() &&
                            unsure_docs > sure_docs / kSurePerUnsure;
         ++splits) {
      absl::c_pop_heap(unsure, fewer);
      const auto [posting, cell] = std::move(unsure.back());
      unsure.pop_back();
      unsure_docs -= posting.docs_count;
      if (!covering_apart) {
        take_covering(cell);
      }
      const auto level = cell.level() + _options.level_mod();
      for (auto child = cell.child_begin(level); child != cell.child_end(level);
           child = child.next()) {
        if (region->MayMeet(child)) {
          visit(child);
        }
      }
    }
    for (const auto& left : unsure) {
      take(left.posting);
    }
  }

  template<typename Posting, typename Find, typename Take, typename Wants>
  void WalkOutwards(bool points_only, Find&& find, Take&& take,
                    Wants&& wants) const {
    const auto region = Open(points_only);
    struct Ahead {
      double distance;
      S2CellId cell;
    };
    const auto farther = [](const Ahead& l, const Ahead& r) {
      return l.distance > r.distance;
    };
    std::vector<Ahead> ahead;
    const auto add = [&](S2CellId cell) {
      ahead.push_back({region->DistanceTo(cell), cell});
      absl::c_push_heap(ahead, farther);
    };
    for (int face = 0; face != S2CellId::kNumFaces; ++face) {
      add(S2CellId::FromFace(face));
    }
    while (!ahead.empty() && wants(ahead.front().distance)) {
      absl::c_pop_heap(ahead, farther);
      const auto cell = ahead.back().cell;
      ahead.pop_back();
      auto step = 1;
      if (cell.level() >= _options.min_level()) {
        const Posting* posting = find(TermOf(cell));
        const bool splits = cell.level() < _options.true_max_level() &&
                            posting && posting->docs_count > kFewDocs;
        if (posting && !splits) {
          take(*posting);
        }
        if (splits || _options.optimize_for_space()) {
          TakeCovering<Posting>(cell, points_only, find, take);
        }
        if (!splits) {
          continue;
        }
        step = _options.level_mod();
      }
      const auto level = cell.level() + step;
      for (auto child = cell.child_begin(level); child != cell.child_end(level);
           child = child.next()) {
        add(child);
      }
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

  CellSearch(const CellOptions& options, const Asked& asked,
             std::vector<std::string_view> markers);

  static ptr Begin(std::unique_ptr<CellSearch> search,
                   std::span<const S2CellId> bounds);

  virtual std::unique_ptr<CellRegion> Open(bool points_only) const = 0;

 private:
  std::string TermOf(S2CellId cell, bool covering = false) const {
    return geo_terms::Term(cell, covering, _options.marker_character());
  }

  template<typename Posting, typename Find, typename Take>
  void TakeCovering(S2CellId cell, bool points_only, Find&& find,
                    Take&& take) const {
    if (points_only) {
      return;
    }
    if (const Posting* posting = find(TermOf(cell, /*covering=*/true))) {
      take(*posting);
    }
  }

  static constexpr uint32_t kFewDocs = 16;
  static constexpr uint64_t kSurePerUnsure = 4;
  static constexpr size_t kMostSplits = 256;
  static constexpr size_t kMostFirstCells = 2048;

  void AddFirstCells(CellRegion& region, S2CellId cell);

  CellOptions _options;
  Asked _asked;
  std::vector<std::string_view> _markers;
  std::vector<S2CellId> _first;
};

}  // namespace irs::geo
