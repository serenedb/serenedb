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

#include <absl/strings/str_cat.h>
#include <s2/s2closest_edge_query.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <numbers>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/geo/shapes.hpp"

namespace {

using irs::geo::GlobeDistance;
using irs::geo::GlobeNearest;
using irs::geo::GlobeShape;
using irs::geo::Point;
using tests::geo::Coordinates;
using tests::geo::Random;
using tests::geo::RandomShape;
using tests::geo::Shapes;
using tests::geo::Uniform;

constexpr double kInfinity = std::numeric_limits<double>::infinity();

double GapByS2(const GlobeShape& left, const GlobeShape& right) {
  S2ClosestEdgeQuery query{&right.Index()};
  query.mutable_options()->set_include_interiors(true);
  S2ClosestEdgeQuery::ShapeIndexTarget target{&left.Index()};
  target.set_include_interiors(true);
  return query.GetDistance(&target).length2();
}

double GapOf(const GlobeNearest& nearest) {
  return (irs::geo::PointAt(nearest.left) - irs::geo::PointAt(nearest.right))
    .Norm2();
}

double Noise(double gap) {
  constexpr double kOfPlaces = 4e-15;
  return kOfPlaces * (kOfPlaces + std::sqrt(gap)) + 1e-13 * gap;
}

std::string Star(Random& random, const Point& middle, double size,
                 int corners) {
  std::vector<Point> ring;
  for (int at = 0; at != corners; ++at) {
    const auto angle = 2 * std::numbers::pi * at / corners;
    const auto reach = Uniform(random, size / 2, size);
    ring.push_back(
      {middle.x + reach * std::cos(angle), middle.y + reach * std::sin(angle)});
  }
  ring.push_back(ring.front());
  return absl::StrCat("POLYGON((", Coordinates(ring), "))");
}

TEST(GlobeDistanceTests, NearestEdgesAreThoseOfS2) {
  constexpr size_t kShapes = 60;
  Random random{11};
  GlobeDistance distances;
  for (const auto& [middle, spread, size, corners] :
       {std::tuple{Point{13.4, 52.5}, 1.0, 0.3, 9},
        std::tuple{Point{13.4, 52.5}, 1e-4, 1e-5, 9},
        std::tuple{Point{179.9, 10}, 0.5, 0.3, 120},
        std::tuple{Point{10, 44.5}, 9.0, 5.0, 300},
        std::tuple{Point{0, 80}, 9.0, 0.9, 40},
        std::tuple{Point{0, 0}, 80.0, 9.0, 200}}) {
    std::vector<std::string> texts;
    for (size_t at = 0; at != kShapes; ++at) {
      const Point own{middle.x + Uniform(random, -spread, spread),
                      middle.y + Uniform(random, -spread, spread)};
      texts.push_back(at % 3 == 0 ? Star(random, own, size, corners)
                                  : RandomShape(random, own, size));
    }
    const Shapes shapes{texts};
    size_t apart = 0;
    for (size_t at = 0; at != kShapes; ++at) {
      GlobeShape left;
      left.Read(shapes.At(at));
      for (size_t other = 0; other != kShapes; ++other) {
        GlobeShape right;
        right.Read(shapes.At(other));
        const auto expected = GapByS2(left, right);
        const auto noise = Noise(expected);
        const auto gap = distances.GapBetween(left, right, kInfinity);
        ASSERT_NEAR(gap, expected, noise)
          << shapes.Text(at) << " " << shapes.Text(other);
        const auto nearest =
          distances.Between(left, right, S1ChordAngle::Infinity());
        ASSERT_TRUE(nearest);
        ASSERT_NEAR(GapOf(*nearest), expected, noise)
          << shapes.Text(at) << " " << shapes.Text(other);
        if (expected > 1e-20) {
          ++apart;
          EXPECT_FALSE(distances.Between(
            left, right, S1ChordAngle::FromLength2(expected * (1 - 1e-6))));
          EXPECT_TRUE(distances.Between(
            left, right, S1ChordAngle::FromLength2(expected * (1 + 1e-6))));
        }
      }
    }
    EXPECT_GT(apart, 0);
  }
}

TEST(GlobeDistanceTests, LinesThatCrossMeetWhereTheyCross) {
  const Shapes shapes{{
    "LINESTRING(10 44,20 46)",
    "LINESTRING(15 40,15 50)",
    "LINESTRING(179 1,-179 -1)",
    "LINESTRING(-179 1,179 -1)",
  }};
  GlobeDistance distances;
  for (const auto& [first, second, longitude, latitude] :
       {std::tuple{0, 1, 15.0, 45.12668}, std::tuple{2, 3, 180.0, 0.0}}) {
    GlobeShape left;
    GlobeShape right;
    left.Read(shapes.At(first));
    right.Read(shapes.At(second));
    EXPECT_EQ(distances.GapBetween(left, right, kInfinity), 0);
    const auto nearest =
      distances.Between(left, right, S1ChordAngle::Infinity());
    ASSERT_TRUE(nearest);
    EXPECT_EQ(nearest->left, nearest->right);
    EXPECT_NEAR(std::abs(nearest->left.x), longitude, 1e-9);
    EXPECT_NEAR(nearest->left.y, latitude, 1e-5);
  }
}

TEST(GlobeDistanceTests, PointsFarFromAnAreaAreOutsideOfIt) {
  Random random{12};
  for (const auto& [middle, size] :
       {std::pair{Point{13.4, 52.5}, 1e-4}, std::pair{Point{0, 90}, 20.0},
        std::pair{Point{100, -40}, 50.0}}) {
    const Shapes area{{Star(random, middle, size, 30)}};
    GlobeShape drawn;
    drawn.Read(area.At(0));
    drawn.PrepareToShare();
    for (int i = 0; i != 3000; ++i) {
      const auto point = irs::geo::PointAt(
        i % 2 == 0 ? Point{Uniform(random, -180, 180), Uniform(random, -90, 90)}
                   : Point{middle.x + Uniform(random, -size, size),
                           std::clamp(middle.y + Uniform(random, -size, size),
                                      -90.0, 90.0)});
      GlobeShape fresh;
      fresh.Read(area.At(0));
      ASSERT_EQ(fresh.Contains(point), drawn.Contains(point));
    }
  }
}

}  // namespace
