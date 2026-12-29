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

#include <cmath>
#include <optional>

#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {

class Globe {
 public:
  static constexpr double kTouching = 1e-5;

  static double Rounded(double meters) noexcept {
    constexpr double kPerMeter = 1e8;
    return std::round(meters * kPerMeter) / kPerMeter;
  }

  explicit Globe(const Spheroid& spheroid) noexcept
    : _spheroid{spheroid}, _sphere{spheroid.MeanRadius()} {}

  const Spheroid& OfSpheroid() const noexcept { return _spheroid; }
  const Sphere& OfSphere() const noexcept { return _sphere; }

  double Distance(const Point& from, const Point& to,
                  bool use_spheroid) const noexcept;

  double ShortestPerRadian(bool use_spheroid) const noexcept;
  double LongestPerRadian(bool use_spheroid) const noexcept;
  S1ChordAngle ReachOf(double distance, bool use_spheroid) const;
  S1ChordAngle CertainReachOf(double distance, bool use_spheroid) const;

 private:
  Spheroid _spheroid;
  Sphere _sphere;
};

class GlobeMeter {
 public:
  explicit GlobeMeter(const Globe& globe) noexcept : _globe{globe} {}

  double Distance(const Point& from, const Point& to,
                  bool use_spheroid) noexcept {
    return use_spheroid ? Measure(_globe.OfSpheroid(), _on_spheroid, from, to)
                        : Measure(_globe.OfSphere(), _on_sphere, from, to);
  }

 private:
  template<typename Position>
  struct Place {
    std::optional<Point> at;
    Position position;
  };

  template<typename Surface, typename Places>
  static double Measure(const Surface& surface, Places& places,
                        const Point& from, const Point& to) noexcept {
    const auto move = [&](auto& place, const Point& point) {
      if (place.at != point) {
        place = {point, surface.At(point.x, point.y)};
      }
    };
    move(places[0], from);
    move(places[1], to);
    return surface.Distance(places[0].position, places[1].position);
  }

  Globe _globe;
  std::array<Place<Sphere::Position>, 2> _on_sphere;
  std::array<Place<Spheroid::Position>, 2> _on_spheroid;
};

class GlobeSurroundings {
 public:
  GlobeSurroundings() = default;
  GlobeSurroundings(const GlobeShape& shape, S1ChordAngle reach);

  bool MayHold(const Point& degrees) const noexcept {
    return degrees.y >= _south && degrees.y <= _north &&
           (_west <= _east ? degrees.x >= _west && degrees.x <= _east
                           : degrees.x >= _west || degrees.x <= _east);
  }

 private:
  double _west = -180;
  double _south = -90;
  double _east = 180;
  double _north = 90;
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
