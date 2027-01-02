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

#include <array>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <numbers>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace {

using duckdb::GeometryType;
using duckdb::VertexType;
using irs::geo::Box;
using irs::geo::Location;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::PointInArea;
using irs::geo::Vertices;

using Ring = std::vector<double>;
using Polygon = std::vector<Ring>;

Vertices VerticesOf(const Ring& ring) {
  const auto* const bytes =
    reinterpret_cast<duckdb::const_data_ptr_t>(ring.data());
  return {{bytes, bytes + sizeof(double)}, 2 * sizeof(double), ring.size() / 2};
}

template<typename Sink>
void Feed(std::span<const Polygon> polygons, Sink& sink) {
  const auto size = static_cast<uint32_t>(polygons.size());
  if (size != 1) {
    sink.Begin({GeometryType::MULTIPOLYGON, VertexType::XY}, size);
  }
  for (const auto& rings : polygons) {
    sink.Begin({GeometryType::POLYGON, VertexType::XY},
               static_cast<uint32_t>(rings.size()));
    for (const auto& ring : rings) {
      sink.Part(VerticesOf(ring));
    }
    sink.End();
  }
}

Location LocateInRing(const Ring& ring, const Point& point) {
  bool odd = false;
  for (size_t at = 2; at != ring.size(); at += 2) {
    const Point from{ring[at - 2], ring[at - 1]};
    const Point to{ring[at], ring[at + 1]};
    const auto side = irs::geo::Side(from, to, point);
    if (side == 0 && Box::Of(from, to).Covers(point)) {
      return Location::Boundary;
    }
    if ((from.y > point.y) != (to.y > point.y)) {
      odd ^= (side > 0) == (to.y > from.y);
    }
  }
  return odd ? Location::Interior : Location::Exterior;
}

Location LocateSlowly(std::span<const Polygon> polygons, const Point& point) {
  bool touches = false;
  for (const auto& rings : polygons) {
    bool inside = false;
    bool on_edge = false;
    for (const auto& ring : rings) {
      const auto place = LocateInRing(ring, point);
      on_edge |= place == Location::Boundary;
      inside ^= place == Location::Interior;
    }
    if (inside && !on_edge) {
      return Location::Interior;
    }
    touches |= on_edge;
  }
  return touches ? Location::Boundary : Location::Exterior;
}

class Shapes {
 public:
  explicit Shapes(uint64_t seed) : _random{seed} {}

  Ring RandomRing(const Point& center, double radius, size_t corners,
                  double roughness, double grid) {
    Ring ring;
    for (size_t at = 0; at != corners; ++at) {
      const auto angle = 2 * std::numbers::pi * static_cast<double>(at) /
                         static_cast<double>(corners);
      const auto reach = radius * (1 - roughness * Uniform(0, 1));
      const auto on_grid = [&](double number) {
        return grid > 0 ? std::round(number / grid) * grid : number;
      };
      ring.push_back(on_grid(center.x + reach * std::cos(angle)));
      ring.push_back(on_grid(center.y + reach * std::sin(angle)));
    }
    ring.push_back(ring[0]);
    ring.push_back(ring[1]);
    return ring;
  }

  std::vector<Polygon> Random() {
    const auto roughness = Pick({0., 0.01, 0.3, 0.9});
    const auto grid = Pick({0., 0., 0.125, 1.});
    const auto scale = Pick({1., 1e-9, 1e9});
    const auto offset = Pick({0., 0., 1e6});
    const auto count = 1 + _random() % 3;
    std::vector<Polygon> polygons;
    for (size_t at = 0; at != count; ++at) {
      const Point center{Uniform(-10, 10), Uniform(-10, 10)};
      const auto radius = Uniform(1, 12);
      const auto corners = 3 + _random() % (at == 0 ? 400 : 60);
      auto& rings = polygons.emplace_back();
      rings.push_back(RandomRing(center, radius, corners, roughness, grid));
      if (_random() % 2 == 0) {
        rings.push_back(
          RandomRing(center, radius / 3, 3 + _random() % 50, roughness, grid));
      }
      for (auto& ring : rings) {
        for (auto& number : ring) {
          number = number * scale + offset;
        }
      }
    }
    return polygons;
  }

  Point RandomPoint(std::span<const Polygon> polygons, const Box& bounds) {
    const auto& rings = polygons[_random() % polygons.size()];
    const auto& ring = rings[_random() % rings.size()];
    const auto at = 2 * (_random() % (ring.size() / 2 - 1));
    const Point from{ring[at], ring[at + 1]};
    const Point to{ring[at + 2], ring[at + 3]};
    const Point anywhere{Uniform(bounds.low.x, bounds.high.x),
                         Uniform(bounds.low.y, bounds.high.y)};
    switch (_random() % 6) {
      case 0:
        return from;
      case 1:
        return {std::midpoint(from.x, to.x), std::midpoint(from.y, to.y)};
      case 2:
        return {anywhere.x, from.y};
      case 3:
        return {from.x == 0 ? anywhere.x : std::nextafter(from.x, anywhere.x),
                from.y};
      default:
        return anywhere;
    }
  }

 private:
  double Uniform(double low, double high) {
    return std::uniform_real_distribution{low, high}(_random);
  }
  double Pick(std::initializer_list<double> values) {
    return values.begin()[_random() % values.size()];
  }

  std::mt19937_64 _random;
};

TEST(GeoAreaLocator, AgreesWithTheExactTestOfEveryEdge) {
  constexpr size_t kPoints = 200;
  Shapes shapes{42};
  std::array<size_t, 3> found{};
  for (size_t round = 0; round != 1500; ++round) {
    const auto polygons = shapes.Random();
    PlaneShape shape;
    Feed(polygons, shape);
    PlaneShape prepared;
    Feed(polygons, prepared);
    prepared.PrepareToShare();
    for (size_t at = 0; at != kPoints; ++at) {
      const auto point = shapes.RandomPoint(polygons, shape.Bounds());
      const auto expected = LocateSlowly(polygons, point);
      PointInArea directly{point, at % 2 == 0};
      Feed(polygons, directly);
      ASSERT_EQ(expected, directly.Found()) << round << " " << at;
      ASSERT_EQ(expected, prepared.Locate(point)) << round << " " << at;
      ASSERT_EQ(expected, shape.Locate(point)) << round << " " << at;
      ++found[static_cast<size_t>(expected)];
    }
  }
  for (const auto count : found) {
    EXPECT_LT(20000, count);
  }
}

TEST(GeoAreaLocator, OpenRingsAreClosed) {
  const std::vector<Polygon> open{{{0, 0, 10, 0, 10, 10, 0, 10}}};
  PlaneShape shape;
  Feed(open, shape);
  const std::array points{Point{1, 5}, Point{0, 5}, Point{-1, 5}, Point{0, 0}};
  for (const auto& point : points) {
    PointInArea directly{point, true};
    Feed(open, directly);
    EXPECT_EQ(shape.Locate(point), directly.Found());
  }
  EXPECT_EQ(Location::Boundary, shape.Locate({0, 5}));
}

TEST(GeoAreaLocator, OnlyAreasAreDecidedDirectly) {
  const Ring square{0, 0, 10, 0, 10, 10, 0, 10, 0, 0};
  PointInArea on_line{{5, 5}, true};
  on_line.Begin({GeometryType::LINESTRING, VertexType::XY}, 1);
  on_line.Part(VerticesOf(square));
  EXPECT_EQ(std::nullopt, on_line.Found());

  PointInArea in_nothing{{5, 5}, true};
  in_nothing.Begin({GeometryType::POLYGON, VertexType::XY}, 0);
  EXPECT_EQ(std::nullopt, in_nothing.Found());

  PointInArea without_shell{{5, 5}, true};
  without_shell.Begin({GeometryType::MULTIPOLYGON, VertexType::XY}, 2);
  without_shell.Begin({GeometryType::POLYGON, VertexType::XY}, 2);
  without_shell.Part(VerticesOf({}));
  without_shell.Part(VerticesOf(square));
  EXPECT_EQ(std::nullopt, without_shell.Found());
}

TEST(GeoAreaLocator, NumbersThatAreNotFiniteAreLeftToTheCaller) {
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  for (const auto strange : {kNaN, kInfinity, -kInfinity}) {
    for (size_t number = 2; number != 8; ++number) {
      Ring ring{0, 0, 10, 0, 10, 10, 0, 10, 0, 0};
      ring[number] = strange;
      PointInArea area{{5, 5}, false};
      Feed(std::vector<Polygon>{{ring}}, area);
      EXPECT_EQ(std::nullopt, area.Found());
    }
  }
}

TEST(GeoAreaLocator, APolygonIsLeftOutWhenAsked) {
  Shapes shapes{7};
  const std::vector<Polygon> polygons{
    {shapes.RandomRing({0, 0}, 10, 500, 0.01, 0)},
    {shapes.RandomRing({0, 0}, 5, 500, 0.01, 0)},
  };
  PlaneShape shape;
  Feed(std::span{polygons}.first(1), shape);
  Feed(std::span{polygons}.last(1), shape);
  shape.PrepareToShare();
  ASSERT_EQ(2, shape.PolygonalCount());
  EXPECT_TRUE(shape.LocateInAreas({1, 1}, std::nullopt).inside);
  EXPECT_TRUE(shape.LocateInAreas({1, 1}, 1).inside);
  EXPECT_TRUE(shape.LocateInAreas({1, 1}, 2).inside);
  EXPECT_FALSE(shape.LocateInAreas({7, 0}, 1).inside);
  EXPECT_TRUE(shape.LocateInAreas({7, 0}, 2).inside);
}

}  // namespace
