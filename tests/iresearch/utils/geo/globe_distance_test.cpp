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
#include <s2/r1interval.h>
#include <s2/s1angle.h>
#include <s2/s2closest_edge_query.h>
#include <s2/s2edge_distances.h>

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

const irs::geo::Globe kEarth{irs::geo::Spheroid::Wgs84()};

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

TEST(GlobeDistanceTests, PairsCloseToTheLimitAreMeasured) {
  constexpr size_t kPairs = 20'000;
  Random random{71};
  for (const double flattening :
       {1 / 298.257223563, 1 / 169.9, 1 / 10.2, 0.4, 0.0}) {
    const irs::geo::Globe globe{irs::geo::Spheroid{6378137, flattening}};
    for (const bool use_spheroid : {false, true}) {
      for (const double limit : {0.5, 300.0, 50'000.0, 2e6, 9e6}) {
        size_t decided = 0;
        for (size_t pair = 0; pair != kPairs; ++pair) {
          const auto place = [&] {
            return Point{
              Uniform(random, -180, 180),
              S1Angle::Radians(std::asin(Uniform(random, -1, 1))).degrees()};
          };
          const auto from = place();
          const auto towards = place();
          const auto line = irs::geo::PointAt(from);
          const auto end = irs::geo::PointAt(towards);
          const auto angle = limit / 6.371e6 * Uniform(random, 0.99, 1.01);
          const auto turned =
            S2::GetPointOnLine(line, end, S1Angle::Radians(angle));
          const auto to = irs::geo::DegreesOf(turned);
          const irs::geo::GlobeReach reach{globe, limit, use_spheroid};
          const auto distance =
            irs::geo::Globe::Rounded(globe.Distance(from, to, use_spheroid));
          const auto holds = reach.Holds(line, irs::geo::PointAt(to));
          if (holds) {
            ++decided;
            ASSERT_EQ(distance <= limit, *holds)
              << absl::StrCat(from.x, " ", from.y, " ", to.x, " ", to.y);
          }
          const auto latitudes = irs::geo::LatitudesWithin(
            R1Interval::FromPoint(S1Angle::Degrees(from.y).radians()),
            globe.ReachOf(limit, use_spheroid));
          const irs::geo::GlobeReach around{globe, limit, use_spheroid,
                                            latitudes};
          const auto gap = S1Angle{line, turned}.radians();
          if (gap <= around.certain) {
            ASSERT_LE(distance, limit);
          } else if (gap > around.possible) {
            ASSERT_GT(distance, limit);
          }
        }
        if (!use_spheroid || flattening < 0.01) {
          EXPECT_GT(decided, kPairs * 9 / 10) << limit;
        }
      }
    }
  }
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
        std::tuple{Point{0, 0}, 80.0, 9.0, 200},
        std::tuple{Point{0, 0}, 30.0, 50.0, 4}}) {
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
          distances.Between(kEarth, left, right, /*use_spheroid=*/false);
        ASSERT_TRUE(nearest);
        ASSERT_NEAR(GapOf(*nearest), expected, noise)
          << shapes.Text(at) << " " << shapes.Text(other);
        if (expected > 1e-20) {
          ++apart;
          EXPECT_EQ(distances.GapBetween(left, right, expected * (1 - 1e-6)),
                    kInfinity);
          EXPECT_NEAR(distances.GapBetween(left, right, expected * (1 + 1e-6)),
                      expected, noise);
        }
      }
    }
    EXPECT_GT(apart, 0);
  }
}

double NearestByHand(const irs::geo::Globe& globe, const GlobeShape& left,
                     const GlobeShape& right) {
  auto nearest = kInfinity;
  const auto look = [&](const GlobeShape& corners, const GlobeShape& edges) {
    for (uint32_t corner = 0; corner != corners.VertexCount(); ++corner) {
      const auto from = corners.DegreesAt(corner);
      const auto measure = [&](const Point& to) {
        nearest = std::min(nearest, globe.Distance(from, to, true));
      };
      for (const auto& run : edges.Runs()) {
        for (auto at = run.first; at != run.first + run.size; ++at) {
          measure(edges.DegreesAt(at));
          if (run.role != irs::geo::Role::Point &&
              at + 1 != run.first + run.size) {
            measure(irs::geo::DegreesOf(
              S2::Project(corners.At(corner), edges.At(at), edges.At(at + 1))));
          }
        }
      }
    }
  };
  look(left, right);
  look(right, left);
  return nearest;
}

TEST(GlobeDistanceTests, LongEdgesAreSeenFromEverywhere) {
  Random random{19};
  GlobeDistance distances;
  for (int i = 0; i != 3000; ++i) {
    const auto place = [&] {
      return Point{
        Uniform(random, -180, 180),
        S1Angle::Radians(std::asin(Uniform(random, -1, 1))).degrees()};
    };
    std::vector<Point> corners(2 + random() % 20);
    for (auto& corner : corners) {
      corner = place();
    }
    const Shapes shapes{
      {absl::StrCat("POINT(", Coordinates({place()}), ")"),
       absl::StrCat("LINESTRING(", Coordinates(corners), ")")}};
    GlobeShape point;
    GlobeShape line;
    point.Read(shapes.At(0));
    line.Read(shapes.At(1));
    const auto expected = NearestByHand(kEarth, point, line);
    const auto nearest = distances.Between(kEarth, point, line, true);
    ASSERT_TRUE(nearest);
    ASSERT_NEAR(nearest->meters, expected, 1e-7 + 1e-12 * expected)
      << shapes.Text(0) << " " << shapes.Text(1);
    for (const double part : {0.999999, 1.000001, 1.5}) {
      const auto distance = expected * part;
      ASSERT_EQ(distances.Within(kEarth, point, line, {kEarth, distance, true}),
                part > 1)
        << distance << " " << shapes.Text(0) << " " << shapes.Text(1);
      ASSERT_EQ(distances.Within(kEarth, line, point, {kEarth, distance, true}),
                part > 1)
        << distance << " " << shapes.Text(0) << " " << shapes.Text(1);
    }
  }
}

TEST(GlobeDistanceTests, NearestPlacesAreThoseOnTheSpheroid) {
  Random random{17};
  GlobeDistance distances;
  for (const double flattening : {1 / 298.257223563, 1 / 10.2, 1e-7}) {
    const irs::geo::Globe globe{irs::geo::Spheroid{6378137, flattening}};
    size_t elsewhere = 0;
    for (const double apart : {1e-6, 0.01, 1.0, 30.0, 100.0, 178.0}) {
      for (const int corners : {1, 5, 60}) {
        for (int i = 0; i != 40; ++i) {
          const Point middle{Uniform(random, -180, 180),
                             Uniform(random, -80, 80)};
          auto other = irs::geo::DegreesOf(
            S2::GetPointOnLine(irs::geo::PointAt(middle),
                               irs::geo::PointAt({Uniform(random, -180, 180),
                                                  Uniform(random, -90, 90)}),
                               S1Angle::Degrees(apart)));
          other.y = std::clamp(other.y, -84.0, 84.0);
          const auto size = std::min(apart / 3, 5.0);
          const auto shape = [&](const Point& own) {
            return corners == 1
                     ? absl::StrCat("POINT(", Coordinates({own}), ")")
                     : Star(random, own, size, corners);
          };
          const Shapes shapes{{shape(middle), shape(other)}};
          GlobeShape left;
          GlobeShape right;
          left.Read(shapes.At(0));
          right.Read(shapes.At(1));
          const auto nearest = distances.Between(globe, left, right, true);
          ASSERT_TRUE(nearest);
          if (left.Contains(right.At(0)) || right.Contains(left.At(0))) {
            continue;
          }
          const auto expected = NearestByHand(globe, left, right);
          ASSERT_NEAR(nearest->meters, expected, 1e-8 + 1e-12 * expected)
            << flattening << " " << shapes.Text(0) << " " << shapes.Text(1);
          const auto on_sphere = distances.Between(globe, left, right, false);
          elsewhere += globe.Distance(on_sphere->left, on_sphere->right, true) >
                       expected + 1e-3;
          for (const auto& [distance, is_within] :
               {std::pair{expected * (1 - 1e-9) - 1e-7, false},
                std::pair{expected * (1 + 1e-9) + 1e-7, true}}) {
            ASSERT_EQ(
              distances.Within(globe, left, right, {globe, distance, true}),
              is_within)
              << flattening << " " << absl::StrFormat("%.17g", distance) << " "
              << shapes.Text(0) << " " << shapes.Text(1);
          }
        }
      }
    }
    EXPECT_EQ(elsewhere != 0, flattening > 1e-3);
  }
}

TEST(GlobeDistanceTests, TheEstimateOnASpheroidIsCloseEnough) {
  Random random{18};
  for (const double flattening :
       {1e-9, 1e-3, 1 / 298.257223563, 1 / 10.2, 1 / 3.0, 0.5, 0.8}) {
    const irs::geo::Spheroid spheroid{1, flattening};
    const irs::geo::SpheroidGap gaps{flattening};
    for (int i = 0; i != 20'000; ++i) {
      const auto place = [&] {
        return irs::geo::DegreesOf(S2Point{Uniform(random, -1, 1),
                                           Uniform(random, -1, 1),
                                           Uniform(random, -1, 1)}
                                     .Normalize());
      };
      const auto from = place();
      const auto apart = std::exp(Uniform(random, std::log(1e-8), 1.14));
      const auto to = irs::geo::DegreesOf(
        S2::GetPointOnLine(irs::geo::PointAt(from), irs::geo::PointAt(place()),
                           S1Angle::Radians(apart)));
      const auto left = irs::geo::PointAt(from);
      const auto right = irs::geo::PointAt(to);
      const auto length =
        spheroid.Distance(spheroid.At(from.x, from.y), spheroid.At(to.x, to.y));
      const auto chord = 2 * std::sin(length / 2);
      const auto own = (left - right).Norm2();
      const auto [gap, doubt] =
        gaps.Of(own, gaps.SlopesAt(own), left.z(), right.z());
      ASSERT_NEAR(gap, chord * chord, doubt) << flattening << " " << apart;
      ASSERT_LE(own, gaps.WidestOf(gap + doubt) + 1e-15);
      const auto around = [&](const S2Point& point) {
        auto box = irs::geo::SpaceBox::Nothing();
        for (const double side : {-1.0, 1.0}) {
          const auto reach = side * Uniform(random, 0, apart);
          box.Add(irs::geo::SpacePoint{point.x() + reach, point.y() + reach,
                                       point.z() + reach});
        }
        return box;
      };
      ASSERT_LE(gaps.Bound(around(left), around(right)), gap + doubt + 1e-15);
    }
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
      distances.Between(kEarth, left, right, /*use_spheroid=*/true);
    ASSERT_TRUE(nearest);
    EXPECT_EQ(nearest->meters, 0);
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
