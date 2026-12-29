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
#include <s2/s2closest_edge_query.h>

#include <optional>

#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {

class Globe {
 public:
  static constexpr double kTouching = 1e-5;

  explicit Globe(const Spheroid& spheroid) noexcept
    : _spheroid{spheroid}, _sphere{spheroid.MeanRadius()} {}

  const Spheroid& OfSpheroid() const noexcept { return _spheroid; }
  const Sphere& OfSphere() const noexcept { return _sphere; }

  double Distance(const Point& from, const Point& to,
                  bool use_spheroid) const noexcept;

  double ShortestPerRadian(bool use_spheroid) const noexcept;
  double LongestPerRadian(bool use_spheroid) const noexcept;
  S1ChordAngle ReachOf(double distance, bool use_spheroid) const;

 private:
  Spheroid _spheroid;
  Sphere _sphere;
};

struct GlobeNearest {
  Point left;
  Point right;
};

class GlobeDistance {
 public:
  std::optional<GlobeNearest> Between(const GlobeShape& left,
                                      const GlobeShape& right,
                                      S1ChordAngle limit);

  bool Within(const Globe& globe, const GlobeShape& left,
              const GlobeShape& right, double distance, bool use_spheroid);

 private:
  S2ClosestEdgeQuery _query;
};

}  // namespace irs::geo
