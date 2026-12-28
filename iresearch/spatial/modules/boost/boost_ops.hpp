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

#include "iresearch/spatial/modules/boost/boost_geometry.hpp"

namespace duckdb {

enum class BoostOverlay : uint8_t {
  INTERSECTION,
  UNION,
  DIFFERENCE,
  SYM_DIFFERENCE,
};

BoostGeometry Overlay(BoostOverlay op, const BoostGeometry& lhs,
                      const BoostGeometry& rhs);

BoostGeometry ClosestPoint(const BoostGeometry& lhs, const BoostGeometry& rhs);
BoostGeometry ShortestLine(const BoostGeometry& lhs, const BoostGeometry& rhs);

BoostGeometry Buffer(const BoostGeometry& geom, double distance,
                     int quad_segments);
BoostGeometry ConvexHull(const BoostGeometry& geom);
BoostGeometry Envelope(const BoostGeometry& geom);
BoostGeometry Simplify(const BoostGeometry& geom, double tolerance);
BoostGeometry PointOnSurface(const BoostGeometry& geom);
BoostGeometry Boundary(const BoostGeometry& geom);
BoostGeometry Normalize(const BoostGeometry& geom);
BoostGeometry RemoveRepeatedPoints(const BoostGeometry& geom);

bool IsValid(const BoostGeometry& geom);
bool IsSimple(const BoostGeometry& geom);
bool IsRing(const BoostGeometry& geom);

}  // namespace duckdb
