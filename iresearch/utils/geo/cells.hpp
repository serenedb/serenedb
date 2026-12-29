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

#include <s2/s1chord_angle.h>
#include <s2/s2cell_id.h>
#include <s2/s2region_coverer.h>
#include <s2/s2region_term_indexer.h>

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/search/terms/geo.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

using CellOptions = S2RegionTermIndexer::Options;

struct GeoOptions {
  void Validate(std::string_view analyzer) const;
  CellOptions Cells(bool points_only) const;

  int32_t max_cells{20};
  int32_t min_level{4};
  int32_t max_level{23};
  int8_t level_mod{1};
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
  Box,
  Left,
  Right,
  Below,
  Above,
};

std::vector<std::string> TermsOnPlane(const CellOptions& options,
                                      const GeometryRow& shape, Extent extent,
                                      double distance);

std::vector<std::string> TermsOnGlobe(const CellOptions& options,
                                      const GeometryRow& shape, Extent extent,
                                      S1ChordAngle distance);

std::vector<std::string> TermsOnMapOfGlobe(const CellOptions& options,
                                           const GeometryRow& shape,
                                           Extent extent,
                                           S1ChordAngle distance);

}  // namespace irs::geo
