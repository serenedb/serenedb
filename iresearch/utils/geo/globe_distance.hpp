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

#include <s2/r1interval.h>
#include <s2/s1chord_angle.h>
#include <s2/s2latlng_rect.h>

#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/nearest_leaves.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/geo/space_box.hpp"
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
  void Distances(std::span<const Point> from, std::span<const Point> to,
                 bool use_spheroid, double* meters) const noexcept {
    if (use_spheroid) {
      _spheroid.Distances(from, to, meters);
    } else {
      _sphere.Distances(from, to, meters);
    }
  }

  double ShortestPerRadian(
    bool use_spheroid,
    const R1Interval& latitudes = S2LatLngRect::FullLat()) const noexcept;
  double LongestPerRadian(
    bool use_spheroid,
    const R1Interval& latitudes = S2LatLngRect::FullLat()) const noexcept;
  double TurnOf(
    double distance, bool use_spheroid,
    const R1Interval& latitudes = S2LatLngRect::FullLat()) const noexcept;
  S1ChordAngle ReachOf(
    double distance, bool use_spheroid,
    const R1Interval& latitudes = S2LatLngRect::FullLat()) const;
  double WidestGap(double gap, bool use_spheroid) const noexcept;

 private:
  Spheroid _spheroid;
  Sphere _sphere;
};

class GlobeMeter {
 public:
  explicit GlobeMeter(const Globe& globe) noexcept : _globe{globe} {}

  const Globe& OfGlobe() const noexcept { return _globe; }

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

S2LatLngRect BoundsOnGlobe(const GlobeShape& shape);

R1Interval LatitudesWithin(const R1Interval& latitudes, S1ChordAngle reach);

class GlobeSurroundings {
 public:
  GlobeSurroundings() = default;
  GlobeSurroundings(const GlobeShape& shape, S1ChordAngle reach);

  const R1Interval& Latitudes() const noexcept { return _latitudes; }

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
  R1Interval _latitudes = S2LatLngRect::FullLat();
};

struct GlobeNearest {
  Point left;
  Point right;
  double meters;
};

struct GlobePlaces {
  void Clear() noexcept {
    left.clear();
    right.clear();
  }
  void Add(const Point& on_left, const Point& on_right) {
    left.push_back(on_left);
    right.push_back(on_right);
  }
  size_t Count() const noexcept { return left.size(); }

  GlobeNearest Nearest(const Globe& globe, bool use_spheroid) const noexcept;

  std::vector<Point> left;
  std::vector<Point> right;
};

class SpheroidGap {
 public:
  struct Slopes {
    double Change(double from_z, double to_z) const noexcept {
      const auto apart = from_z - to_z;
      const auto both = from_z + to_z;
      return across * apart * apart - along * both * both;
    }

    double across = 0;
    double along = 0;
  };

  struct Step {
    Slopes slopes;
    double steepest;
  };

  struct Estimate {
    double gap;
    double doubt;
  };

  explicit SpheroidGap(double flattening) noexcept;

  Slopes SlopesAt(double gap) const noexcept;
  double SteepestUpTo(double gap) const noexcept;

  Estimate Of(double gap, const Slopes& slopes, double from_z,
              double to_z) const noexcept {
    return {
      .gap = gap + gap * _excess - slopes.Change(from_z, to_z),
      .doubt = gap * _doubt + kOfPlaces,
    };
  }

  double Bound(const SpaceBox& left, const SpaceBox& right) const noexcept;
  double WidestOf(double gap) const noexcept { return gap * _widest; }

 private:
  static constexpr double kOfPlaces = 2e-20;

  const Step* _steps;
  double _flattening;
  double _excess;
  double _doubt;
  double _widest;
};

struct GlobeReach {
  GlobeReach(const Globe& globe, double distance, bool use_spheroid,
             const R1Interval& latitudes = S2LatLngRect::FullLat()) noexcept;

  std::optional<bool> Holds(const S2Point& from,
                            const S2Point& to) const noexcept {
    return Holds((from - to).Norm2(), from.z(), to.z());
  }

  std::optional<bool> Holds(double gap, double from_z,
                            double to_z) const noexcept {
    if (gap > possible_gap) {
      return false;
    }
    if (gap <= certain_gap) {
      return true;
    }
    const auto [there, doubt] = on_spheroid.Of(gap, slopes, from_z, to_z);
    return std::abs(there - own_gap) <= doubt + slack
             ? std::nullopt
             : std::optional{there < own_gap};
  }

  double distance;
  double certain;
  double possible;
  double certain_gap;
  double possible_gap;
  double own_gap = 0;
  double slack = std::numeric_limits<double>::infinity();
  SpheroidGap on_spheroid;
  SpheroidGap::Slopes slopes;
  bool use_spheroid;
};

struct GlobePair {
  double gap = 0;
  double least = 0;
  uint32_t corner;
  uint32_t edge = 0;
  bool corner_is_left;
  bool in_edge = false;
};

struct GlobeCrossing {
  uint32_t left;
  uint32_t right;
};

class GlobeDistance {
 public:
  std::optional<GlobeNearest> Between(const Globe& globe,
                                      const GlobeShape& left,
                                      const GlobeShape& right,
                                      bool use_spheroid);
  bool AddNearest(const Globe& globe, const GlobeShape& left,
                  const GlobeShape& right, bool use_spheroid,
                  GlobePlaces& places);
  double GapBetween(const GlobeShape& left, const GlobeShape& right,
                    double limit);

  bool Within(const Globe& globe, const GlobeShape& left,
              const GlobeShape& right, const GlobeReach& reach);

  bool Covers(const Globe& globe, const GlobeShape& cover,
              const GlobeShape& covered);

  std::optional<bool> IsNear(const GlobeShape& shape, const S2Point& point,
                             const GlobeReach& reach, double around = 0);

 private:
  struct SeenTogether {
    const RelateShape& left;
    const RelateShape& right;
    double stretch;
  };

  struct SeenPoint {
    const PlaneShape& shape;
    Point point;
    double stretch;
    double around = 0;
  };

  std::optional<bool> IsNear(const SeenPoint& seen, const GlobeReach& reach);
  std::optional<bool> AreNear(const GlobeShape& left, const GlobeShape& right,
                              const GlobeReach& reach);
  std::optional<bool> IsCovered(const GlobeShape& cover,
                                const GlobeShape& covered,
                                const GlobeReach& reach);
  std::optional<SeenTogether> See(const GlobeShape& left,
                                  const GlobeShape& right);
  void AddKept(const GlobeShape& left, const GlobeShape& right,
               GlobePlaces& places) const;

  std::vector<LeafPair> _pairs;
  std::vector<GlobePair> _near;
  GlobePlaces _places;
  GlobeDrawing _drawing;
  PlaneDistance _in_plane;
  NearestEdge _nearest_edge;
  Relate _relate;
};

}  // namespace irs::geo
