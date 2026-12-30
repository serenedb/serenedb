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

#include <boost/geometry.hpp>
#include <boost/geometry/geometries/adapted/boost_variant2.hpp>
#include <boost/geometry/geometries/geometries.hpp>
#include <boost/variant2/variant.hpp>
#include <cmath>
#include <limits>
#include <type_traits>

#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

namespace bg = boost::geometry;

using BoostPoint = bg::model::d2::point_xy<double>;
using BoostLinestring = bg::model::linestring<BoostPoint>;
using BoostPolygon = bg::model::polygon<BoostPoint, true, true>;
using BoostMultiPoint = bg::model::multi_point<BoostPoint>;
using BoostMultiLinestring = bg::model::multi_linestring<BoostLinestring>;
using BoostMultiPolygon = bg::model::multi_polygon<BoostPolygon>;

using BoostSingle =
  boost::variant2::variant<BoostPoint, BoostLinestring, BoostPolygon,
                           BoostMultiPoint, BoostMultiLinestring,
                           BoostMultiPolygon>;

enum class BoostDimension : uint8_t {
  POINTLIKE = 0,
  LINEAR = 1,
  AREAL = 2,
};

inline BoostDimension GetDimension(const BoostSingle& geom) {
  switch (geom.index()) {
    case 0:
    case 3:
      return BoostDimension::POINTLIKE;
    case 1:
    case 4:
      return BoostDimension::LINEAR;
    default:
      return BoostDimension::AREAL;
  }
}

template<typename Part>
BoostSingle EmptyPart() {
  if constexpr (std::is_same_v<Part, BoostPoint>) {
    constexpr auto kNone = std::numeric_limits<double>::quiet_NaN();
    return BoostPoint{kNone, kNone};
  } else {
    return Part{};
  }
}

inline bool IsEmpty(const BoostSingle& geom) {
  if (const auto* point = boost::variant2::get_if<BoostPoint>(&geom)) {
    return std::isnan(point->x()) && std::isnan(point->y());
  }
  return boost::variant2::visit(
    [](const auto& part) { return bg::is_empty(part); }, geom);
}

class BoostGeometry {
 public:
  BoostGeometry() : parts_(1, BoostSingle{BoostPoint{}}), collection_(false) {}
  explicit BoostGeometry(BoostSingle part) : collection_(false) {
    parts_.push_back(std::move(part));
  }
  explicit BoostGeometry(irs::TrackedVector<BoostSingle> parts)
    : parts_(std::move(parts)), collection_(true) {}

  bool IsCollection() const { return collection_; }

  bool IsEmpty() const { return absl::c_all_of(parts_, duckdb::IsEmpty); }

  const BoostSingle& Single() const { return parts_.front(); }

  const irs::TrackedVector<BoostSingle>& Parts() const { return parts_; }

 private:
  irs::TrackedVector<BoostSingle> parts_;
  bool collection_;
};

//----------------------------------------------------------------------------------------------------------------------
// Predicates
//
// bg::within and bg::covered_by do not compile across the full type matrix, and
// neither does any predicate once a GEOMETRYCOLLECTION is involved. bg::relate
// does compile for every single-geometry pair, so every predicate goes through
// a DE-9IM mask instead of its named algorithm -- which is also how PostGIS
// defines them.
//----------------------------------------------------------------------------------------------------------------------
enum class BoostPredicate : uint8_t {
  INTERSECTS,
  DISJOINT,
  CONTAINS,
  WITHIN,
  COVERS,
  COVERED_BY,
  TOUCHES,
  CROSSES,
  OVERLAPS,
  EQUALS,
  CONTAINS_PROPERLY,
  WITHIN_PROPERLY,
};

bool EvalPredicate(BoostPredicate pred, const BoostGeometry& lhs,
                   const BoostGeometry& rhs);

}  // namespace duckdb
