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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <s2/s1angle.h>
#include <s2/s1interval.h>
#include <s2/s2edge_distances.h>
#include <s2/s2latlng.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2latlng_rect_bounder.h>
#include <s2/s2loop.h>
#include <s2/s2pointutil.h>

#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/utils/geo/statistics.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/geo/shapes.hpp"

namespace {

using duckdb::GeometryExtent;
using duckdb::GeometryModel;
using duckdb::GeometryType;
using irs::geo::Longitudes;

constexpr double kSlack = 1e-9;

struct Position {
  S2Point Point() const {
    return S2LatLng::FromDegrees(latitude, longitude).ToPoint();
  }

  double longitude;
  double latitude;
};

using Line = std::vector<Position>;

template<typename T>
void Append(std::string& wkb, T value) {
  wkb.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

std::string Wkb(GeometryType type, std::span<const Line> lines) {
  std::string wkb;
  Append(wkb, uint8_t{1});
  Append(wkb, static_cast<uint32_t>(type));
  if (type == GeometryType::POLYGON) {
    Append(wkb, static_cast<uint32_t>(lines.size()));
  }
  for (const auto& line : lines) {
    if (type != GeometryType::POINT) {
      Append(wkb, static_cast<uint32_t>(line.size()));
    }
    for (const auto& [longitude, latitude] : line) {
      Append(wkb, longitude);
      Append(wkb, latitude);
    }
  }
  return wkb;
}

std::string Wkb(GeometryType type, const Line& line) {
  return Wkb(type, std::span{&line, 1});
}

GeometryExtent BoxOf(std::string_view wkb) {
  auto extent = GeometryExtent::Empty();
  bool empty = false;
  irs::geo::ExtendOnSphere(duckdb::string_t{wkb}, extent, empty);
  EXPECT_FALSE(empty);
  return extent;
}

bool HasLongitude(const Longitudes& arc, double longitude) {
  return irs::geo::Eastward(arc.west, longitude) <= arc.Width() + kSlack ||
         irs::geo::Eastward(longitude, arc.west) <= kSlack;
}

bool Covers(const GeometryExtent& box, const Position& at) {
  const bool at_a_pole = std::abs(at.latitude) > irs::geo::kPole - 1e-6;
  return at.latitude >= box.y_min - kSlack &&
         at.latitude <= box.y_max + kSlack &&
         (at_a_pole || HasLongitude(box.GetLongitudes(), at.longitude));
}

bool CoversBox(const GeometryExtent& box, const GeometryExtent& part) {
  const auto arc = part.GetLongitudes();
  for (int i = 0; i <= 8; ++i) {
    const auto longitude =
      std::remainder(arc.west + arc.Width() * i / 8, irs::geo::kFullCircle);
    if (!Covers(box, {longitude, part.y_min}) ||
        !Covers(box, {longitude, part.y_max})) {
      return false;
    }
  }
  return true;
}

std::string Show(const GeometryExtent& box) {
  return absl::StrFormat("[%.17g %.17g, %.17g %.17g]", box.x_min, box.y_min,
                         box.x_max, box.y_max);
}

std::string Show(const Line& line) {
  return absl::StrJoin(line, ", ", [](std::string* out, const Position& at) {
    absl::StrAppendFormat(out, "%.17g %.17g", at.longitude, at.latitude);
  });
}

void ExpectSameBox(const GeometryExtent& actual, const S2LatLngRect& expected) {
  const auto arc = actual.GetLongitudes();
  const auto degrees = [](double radians) {
    return radians / irs::geo::kRadian;
  };
  const auto south = degrees(expected.lat_lo().radians());
  const auto north = degrees(expected.lat_hi().radians());
  EXPECT_NEAR(actual.y_min, south, kSlack);
  EXPECT_NEAR(actual.y_max, north, kSlack);
  if (actual.y_min == -irs::geo::kPole || actual.y_max == irs::geo::kPole) {
    EXPECT_TRUE(arc.IsAll());
  } else if (expected.lng().is_full()) {
    EXPECT_NEAR(arc.Width(), irs::geo::kFullCircle, kSlack);
  } else {
    EXPECT_NEAR(arc.Width(), degrees(expected.lng().GetLength()), kSlack);
    EXPECT_NEAR(std::remainder(arc.west - degrees(expected.lng().lo()), 360), 0,
                kSlack);
  }
}

class Globe {
 public:
  explicit Globe(uint64_t seed) : _random{seed} {}

  double Between(double from, double to) {
    return std::uniform_real_distribution<double>{from, to}(_random);
  }

  int Pick(int count) {
    return std::uniform_int_distribution<int>{0, count - 1}(_random);
  }

  double Size() { return std::pow(10, Between(-5, 2)); }

  Position Anywhere() {
    constexpr std::array kLongitudes = {-180.0, -90.0, 0.0, 90.0, 180.0};
    constexpr std::array kLatitudes = {-90.0, -89.9999, 0.0, 89.9999, 90.0};
    return {
      Pick(8) == 0 ? kLongitudes[Pick(kLongitudes.size())] : Between(-180, 180),
      Pick(8) == 0 ? kLatitudes[Pick(kLatitudes.size())]
                   : std::asin(Between(-1, 1)) / irs::geo::kRadian,
    };
  }

  Position Near(const Position& at, double size) {
    const auto longitude = at.longitude + Between(-size, size);
    return {
      std::remainder(longitude, irs::geo::kFullCircle),
      std::clamp(at.latitude + Between(-size, size), -irs::geo::kPole,
                 irs::geo::kPole),
    };
  }

  Line Path(int vertices) {
    const auto size = Size();
    Line line{Anywhere()};
    while (static_cast<int>(line.size()) != vertices) {
      line.push_back(Pick(16) == 0 ? line.back() : Near(line.back(), size));
    }
    return line;
  }

  Line Star(int vertices, double radius) {
    const auto frame = S2::GetFrame(Anywhere().Point());
    Line ring;
    for (int i = 0; i != vertices; ++i) {
      const auto turn =
        2 * std::numbers::pi * (i + Between(0.1, 0.9)) / vertices;
      const auto away = radius * Between(0.7, 1) * irs::geo::kRadian;
      const S2LatLng at{S2::FromFrame(
        frame, S2Point{std::sin(away) * std::cos(turn),
                       std::sin(away) * std::sin(turn), std::cos(away)})};
      ring.push_back({at.lng().degrees(), at.lat().degrees()});
    }
    if (Pick(2) == 0) {
      absl::c_reverse(ring);
    }
    return ring;
  }

 private:
  std::mt19937_64 _random;
};

bool IsAntipodal(const Position& a, const Position& b) {
  return (a.Point() + b.Point()).Norm() < 1e-9;
}

void ExpectCoversArcs(const GeometryExtent& box, const Line& line) {
  for (size_t i = 1; i < line.size(); ++i) {
    if (IsAntipodal(line[i - 1], line[i])) {
      EXPECT_TRUE(box.GetLongitudes().IsAll());
      EXPECT_EQ(box.y_min, -irs::geo::kPole);
      EXPECT_EQ(box.y_max, irs::geo::kPole);
      continue;
    }
    for (int step = 0; step <= 16; ++step) {
      const S2LatLng at{
        S2::Interpolate(line[i - 1].Point(), line[i].Point(), step / 16.0)};
      EXPECT_TRUE(Covers(box, {at.lng().degrees(), at.lat().degrees()}))
        << at.ToStringInDegrees() << " of edge " << i;
    }
  }
}

duckdb::Vector Blobs(const duckdb::LogicalType& type,
                     std::span<const std::string> rows) {
  duckdb::Vector out{type, rows.size()};
  duckdb::FlatVector::SetSize(out, rows.size());
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out);
  for (size_t i = 0; i != rows.size(); ++i) {
    data[i] = duckdb::StringVector::AddStringOrBlob(out, rows[i].data(),
                                                    rows[i].size());
  }
  return out;
}

TEST(GeographyTests, LongitudesAreArcsOfACircle) {
  Globe globe{1};
  const auto arc = [&] -> Longitudes {
    if (globe.Pick(10) == 0) {
      return Longitudes::All();
    }
    const auto west = globe.Anywhere().longitude;
    return {west, globe.Pick(6) == 0 ? west : globe.Anywhere().longitude};
  };
  const auto interval = [](const Longitudes& of) {
    if (of.IsAll()) {
      return S1Interval::Full();
    }
    const auto west = of.west * irs::geo::kRadian;
    return of.Width() == 0 ? S1Interval::FromPoint(west)
                           : S1Interval{west, of.east * irs::geo::kRadian};
  };
  for (int i = 0; i != 100000; ++i) {
    const auto a = arc();
    const auto b = arc();
    SCOPED_TRACE(absl::StrCat(a.west, " ", a.east, ", ", b.west, " ", b.east));
    const auto merged = a.Merged(b);
    for (const auto& part : {a, b}) {
      for (int step = 0; step <= 8; ++step) {
        ASSERT_TRUE(HasLongitude(merged, part.west + part.Width() * step / 8));
      }
    }
    ASSERT_NEAR(merged.Width() * irs::geo::kRadian,
                interval(a).Union(interval(b)).GetLength(), kSlack);
    ASSERT_NEAR(merged.Width(), b.Merged(a).Width(), kSlack);
    ASSERT_EQ(a.Overlaps(b), b.Overlaps(a));
    const auto grown = interval(a).Expanded(2 * kSlack);
    const auto shrunk = interval(a).Expanded(-2 * kSlack);
    ASSERT_TRUE(!a.Overlaps(b) || grown.Intersects(interval(b)));
    ASSERT_TRUE(a.Overlaps(b) || !shrunk.Intersects(interval(b)));
    ASSERT_TRUE(!a.Covers(b) || interval(a).Contains(interval(b)));
  }
}

TEST(GeographyTests, BoxesOfLinesCoverTheirArcs) {
  Globe globe{2};
  for (int i = 0; i != 20000; ++i) {
    const auto line = globe.Path(2 + globe.Pick(5));
    SCOPED_TRACE(Show(line));
    const auto box = BoxOf(Wkb(GeometryType::LINESTRING, line));
    SCOPED_TRACE(Show(box));
    ExpectCoversArcs(box, line);
    if (HasFailure()) {
      return;
    }
  }
}

TEST(GeographyTests, BoxesOfLinesAreAsTightAsS2) {
  Globe globe{3};
  int compared = 0;
  while (compared != 20000) {
    const auto line = globe.Path(2 + globe.Pick(5));
    S2LatLngRectBounder bounder;
    bool clear = true;
    for (size_t i = 0; i != line.size(); ++i) {
      bounder.AddLatLng(
        S2LatLng::FromDegrees(line[i].latitude, line[i].longitude));
      clear = clear && std::abs(line[i].latitude) < 89.9 &&
              (i == 0 || std::abs(irs::geo::ShorterTurn(
                           line[i - 1].longitude, line[i].longitude)) < 179.9);
    }
    if (!clear) {
      continue;
    }
    ++compared;
    SCOPED_TRACE(Show(line));
    const auto box = BoxOf(Wkb(GeometryType::LINESTRING, line));
    SCOPED_TRACE(Show(box));
    ExpectSameBox(box, bounder.GetBound());
    if (HasFailure()) {
      return;
    }
  }
}

TEST(GeographyTests, BoxesOfRingsHoldTheirSmallerSide) {
  Globe globe{4};
  for (int i = 0; i != 20000; ++i) {
    const bool smaller_inside = globe.Pick(4) != 0;
    const auto radius = smaller_inside ? std::min(globe.Size(), 80.0)
                                       : 180 - globe.Between(5, 40);
    auto ring = globe.Star(4 + globe.Pick(20), radius);
    std::vector<S2Point> points;
    for (const auto& at : ring) {
      points.push_back(at.Point());
    }
    S2Loop loop;
    loop.set_s2debug_override(S2Debug::DISABLE);
    loop.Init(points);
    loop.Normalize();
    ring.push_back(ring.front());
    SCOPED_TRACE(Show(ring));
    const auto box = BoxOf(Wkb(GeometryType::POLYGON, ring));
    SCOPED_TRACE(Show(box));
    ExpectCoversArcs(box, ring);
    ExpectSameBox(box, loop.GetRectBound());
    if (HasFailure()) {
      return;
    }
  }
}

TEST(GeographyTests, ARingOfHalfTheGlobeHasBothSides) {
  for (const auto& ring :
       {Line{{0, 10}, {90, -10}, {180, 10}, {-90, -10}, {0, 10}},
        Line{{0, 0}, {120, 0}, {-120, 0}, {0, 0}},
        Line{{0, 90}, {0, 0}, {0, -90}, {179.9999999999, 0}, {0, 90}}}) {
    SCOPED_TRACE(Show(ring));
    const auto box = BoxOf(Wkb(GeometryType::POLYGON, ring));
    EXPECT_TRUE(box.GetLongitudes().IsAll());
    EXPECT_EQ(box.y_min, -irs::geo::kPole);
    EXPECT_EQ(box.y_max, irs::geo::kPole);
  }
}

TEST(GeographyTests, ZonesCoverTheirRows) {
  constexpr size_t kRows = 64;
  constexpr double kWidestBulge = 0.0013;
  const auto type = duckdb::LogicalType::GEOGRAPHY();
  Globe globe{5};
  for (int i = 0; i != 6000; ++i) {
    const auto shape = std::array{GeometryType::POINT, GeometryType::LINESTRING,
                                  GeometryType::POLYGON}[globe.Pick(3)];
    const auto center = globe.Anywhere();
    const auto spread = globe.Size();
    const auto size = globe.Size() / 50;
    const bool is_scattered = globe.Pick(2) == 0;
    const bool has_large = globe.Pick(4) == 0;
    const bool has_empty = globe.Pick(4) == 0;
    std::vector<std::string> rows;
    std::vector<std::string_view> filled;
    rows.reserve(kRows);
    for (size_t row = 0; row != kRows; ++row) {
      if (has_empty && globe.Pick(16) == 0) {
        constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
        rows.push_back(shape == GeometryType::POINT
                         ? Wkb(shape, Line{{kNan, kNan}})
                         : Wkb(shape, std::span<const Line>{}));
        if (shape == GeometryType::LINESTRING) {
          Append(rows.back(), uint32_t{0});
        }
        continue;
      }
      Line line{globe.Near(is_scattered ? globe.Anywhere() : center, spread)};
      const auto reach = has_large && globe.Pick(8) == 0 ? globe.Size() : size;
      while (shape != GeometryType::POINT && line.size() != 5) {
        line.push_back(globe.Near(line.front(), reach));
      }
      if (shape == GeometryType::POLYGON) {
        line.back() = line.front();
      }
      filled.push_back(rows.emplace_back(Wkb(shape, line)));
    }
    const auto blobs = Blobs(type, rows);
    irs::geo::ShapeCensus census;
    census.Add(blobs, kRows);
    const auto stats = irs::geo::StatisticsOf(
      type, irs::geo::Shred(blobs, kRows, census.Layout()), kRows);
    const auto& zone = duckdb::GeometryStats::GetExtent(stats);
    SCOPED_TRACE(Show(zone));
    auto one_by_one = duckdb::GeometryStats::CreateEmpty(type);
    for (const auto& row : rows) {
      duckdb::GeometryStats::Update(one_by_one, duckdb::string_t{row});
    }
    ASSERT_EQ(duckdb::GeometryStats::GetFlags(one_by_one).flags,
              duckdb::GeometryStats::GetFlags(stats).flags);
    ASSERT_EQ(duckdb::GeometryStats::GetTypes(one_by_one).ToString(true),
              duckdb::GeometryStats::GetTypes(stats).ToString(true));
    auto exact = GeometryExtent::Empty();
    for (const auto row : filled) {
      const auto box = BoxOf(row);
      ASSERT_TRUE(CoversBox(zone, box)) << Show(box);
      exact.Merge(box, GeometryModel::SPHERE);
    }
    ASSERT_LE(zone.y_max, exact.y_max + kWidestBulge) << Show(exact);
    ASSERT_GE(zone.y_min, exact.y_min - kWidestBulge) << Show(exact);
  }
}

TEST(GeographyTests, ArcsStayInTheCoverOfTheirVertices) {
  Globe globe{6};
  for (int i = 0; i != 20000; ++i) {
    const auto line = globe.Path(2 + globe.Pick(5));
    SCOPED_TRACE(Show(line));
    auto vertices = GeometryExtent::Empty();
    for (const auto& at : line) {
      vertices.Merge(BoxOf(Wkb(GeometryType::POINT, Line{at})),
                     GeometryModel::SPHERE);
    }
    const auto cover = irs::geo::CoverArcs(vertices);
    SCOPED_TRACE(Show(cover));
    const auto box = BoxOf(Wkb(GeometryType::LINESTRING, line));
    ASSERT_TRUE(CoversBox(cover, box)) << Show(box);
    const auto plane = irs::geo::SphereToPlane(box);
    for (const auto& [longitude, latitude] : line) {
      ASSERT_LE(plane.x_min, longitude);
      ASSERT_GE(plane.x_max, longitude);
      ASSERT_LE(plane.y_min, latitude);
      ASSERT_GE(plane.y_max, latitude);
    }
  }
}

TEST(GeographyTests, ShortEdgesAreAsExactAsLongOnes) {
  using irs::geo::Measure;
  using irs::geo::Spheroid;
  constexpr double kNoiseOfArea = 1e-4;
  constexpr double kNoiseOfSum = 0.02;
  constexpr double kNoiseOfLength = 4e-8;
  const std::array spheroids{
    Spheroid{6378137, 1 / 298.257223563},
    Spheroid{6378206.4, 1 / 294.978698213898},
    Spheroid{6371000, 0},
  };
  Globe globe{31};
  for (const auto& spheroid : spheroids) {
    for (int round = 0; round != 4000; ++round) {
      const auto radius = std::pow(10, globe.Between(-5.5, -0.5));
      auto ring = globe.Star(3 + globe.Pick(10), radius);
      ring.push_back(ring.front());
      double area = 0;
      double length = 0;
      double turned = 0;
      double around = 0;
      for (size_t at = 1; at != ring.size(); ++at) {
        const auto& from = ring[at - 1];
        const auto& to = ring[at];
        const auto edge =
          spheroid.Connect(spheroid.At(from.longitude, from.latitude),
                           spheroid.At(to.longitude, to.latitude),
                           /*with_area=*/true);
        area += edge.area;
        length += edge.length;
        const auto turn = irs::geo::ShorterTurn(from.longitude, to.longitude);
        turned += turn;
        around += std::abs(turn) * irs::geo::kRadian;
      }
      if (std::abs(turned) > 1) {
        continue;
      }
      const std::vector rows{Wkb(GeometryType::POLYGON, ring)};
      std::vector<duckdb::Vector> args;
      args.push_back(Blobs(duckdb::LogicalType::GEOGRAPHY(), rows));
      args.emplace_back(duckdb::Value::BOOLEAN(true), duckdb::count_t{1});
      const auto measure = [&](Measure what) {
        duckdb::Vector result{duckdb::LogicalType::DOUBLE};
        irs::geo::MeasureOnGlobe(what, spheroid, args, 1, result);
        return result.GetValue(0).GetValue<double>();
      };
      const auto size = radius * irs::geo::kRadian * spheroid.MeanRadius();
      EXPECT_NEAR(measure(Measure::Area), std::abs(area),
                  1e-9 * size * size +
                    kNoiseOfArea * static_cast<double>(ring.size()) +
                    kNoiseOfSum * around)
        << Show(ring);
      EXPECT_NEAR(measure(Measure::Perimeter), length,
                  kNoiseOfLength * static_cast<double>(ring.size()))
        << Show(ring);
    }
  }
}

TEST(GeographyTests, DistancesOfManyPointsAreThoseOfEachPair) {
  using irs::geo::Point;
  using irs::geo::Sphere;
  using irs::geo::Spheroid;
  constexpr double kNoise = 4e-8;
  constexpr size_t kPairs = 1000;
  const std::array spheroids{
    Spheroid{6378137, 1 / 298.257223563},
    Spheroid{6378206.4, 1 / 294.978698213898},
    Spheroid{71492000, 1 / 15.4144},
    Spheroid{6371000, 0},
  };
  Globe globe{37};
  for (const auto& spheroid : spheroids) {
    const auto noise = kNoise * spheroid.EquatorialRadius() / 6378137;
    const Sphere sphere{spheroid.MeanRadius()};
    for (int round = 0; round != 20; ++round) {
      std::vector<Point> from;
      std::vector<Point> to;
      for (size_t at = 0; at != kPairs; ++at) {
        const auto start = globe.Anywhere();
        const auto end = [&] -> Position {
          switch (globe.Pick(4)) {
            case 0:
              return globe.Near(start, globe.Size());
            case 1: {
              const auto away = globe.Size();
              const auto opposite = globe.Near(start, away);
              return {std::remainder(opposite.longitude + 180, 360),
                      -opposite.latitude};
            }
            default:
              return globe.Anywhere();
          }
        }();
        from.push_back({start.longitude, start.latitude});
        to.push_back({end.longitude, end.latitude});
      }
      std::vector<double> lengths(kPairs);
      std::vector<double> back(kPairs);
      std::vector<double> from_one(kPairs);
      spheroid.Distances(from, to, lengths.data());
      spheroid.Distances(to, from, back.data());
      spheroid.Distances({from.data(), 1}, to, from_one.data());
      const auto one = spheroid.At(from[0].x, from[0].y);
      for (size_t at = 0; at != kPairs; ++at) {
        const auto start = spheroid.At(from[at].x, from[at].y);
        const auto end = spheroid.At(to[at].x, to[at].y);
        const auto pair =
          absl::StrFormat("%.17g %.17g, %.17g %.17g", from[at].x, from[at].y,
                          to[at].x, to[at].y);
        ASSERT_NEAR(lengths[at],
                    spheroid.Connect(start, end, /*with_area=*/false).length,
                    noise)
          << pair;
        ASSERT_EQ(lengths[at], spheroid.Distance(start, end)) << pair;
        ASSERT_EQ(lengths[at], back[at]) << pair;
        ASSERT_EQ(from_one[at], spheroid.Distance(one, end)) << pair;
      }
      sphere.Distances(from, to, lengths.data());
      sphere.Distances(to, from, back.data());
      for (size_t at = 0; at != kPairs; ++at) {
        const S1Angle angle{
          S2LatLng::FromDegrees(from[at].y, from[at].x).ToPoint(),
          S2LatLng::FromDegrees(to[at].y, to[at].x).ToPoint()};
        ASSERT_NEAR(lengths[at], angle.radians() * sphere.Radius(), noise);
        ASSERT_EQ(lengths[at], back[at]);
      }
    }
  }
}

TEST(GeographyTests, APoleIsReachedFromEveryLatitude) {
  constexpr double kDegrees = 1e-12;
  for (const auto& spheroid :
       {irs::geo::Spheroid{6371008.771415059, 0},
        irs::geo::Spheroid{6378137, 1 / 298.257223563}}) {
    for (int half_degrees = -180; half_degrees != 180; ++half_degrees) {
      const auto from = spheroid.At(30, half_degrees * 0.5);
      const irs::geo::GeodesicLine north{spheroid, from, {0, 1}};
      auto distance = spheroid.Distance(from, spheroid.At(30, 90));
      for (int step = 0; step != 4; ++step) {
        const auto [longitude, latitude, azimuth] = north.At(distance);
        ASSERT_NEAR(90, latitude, kDegrees) << half_degrees;
        ASSERT_TRUE(longitude == 30 || std::abs(longitude) == 150) << longitude;
        ASSERT_EQ(0, azimuth.sin);
        distance = std::nextafter(distance, 0);
      }
    }
  }
}

TEST(GeographyTests, TheCentroidOfAnAreaOfAnySizeIsInItsMiddle) {
  for (const auto& middle :
       {irs::geo::Point{13.4, 52.5}, irs::geo::Point{0, 0},
        irs::geo::Point{179.9999, -10}, irs::geo::Point{30, 89.9999}}) {
    const auto up = irs::geo::PointAt(middle);
    const auto east = S2::Ortho(up);
    const auto north = up.CrossProd(east);
    for (const double radius : {1e-7, 1e-6, 1e-5, 1e-4, 1e-3, 1e-2, 0.1, 1.0}) {
      constexpr int kCorners = 7;
      std::vector<irs::geo::Point> ring;
      for (int at = 0; at <= kCorners; ++at) {
        const auto angle = 2 * std::numbers::pi * (at % kCorners) / kCorners;
        ring.push_back(irs::geo::DegreesOf(
          up * std::cos(radius) +
          (east * std::cos(angle) + north * std::sin(angle)) *
            std::sin(radius)));
      }
      const tests::geo::Shapes shapes{
        {absl::StrCat("POLYGON((", tests::geo::Coordinates(ring), "))")}};
      irs::geo::GlobeShape shape;
      shape.Read(shapes.At(0));
      const auto centroid = irs::geo::CentroidOnGlobe(shape);
      ASSERT_TRUE(centroid);
      EXPECT_LT(irs::geo::PointAt(*centroid).Angle(up), 1e-15 / radius + 1e-14)
        << shapes.Text(0);
    }
  }
}

TEST(GeographyTests, OnlyNumbersAreOnTheGlobe) {
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  const std::vector<std::string> shapes = {
    Wkb(GeometryType::POINT, {{1, 2}}),
    Wkb(GeometryType::POINT, {{kNan, kNan}}),
    Wkb(GeometryType::POINT, {{kNan, 2}}),
    Wkb(GeometryType::POINT, {{1, -kInfinity}}),
    Wkb(GeometryType::LINESTRING, {{190, 0}, {0, 0}}),
    Wkb(GeometryType::LINESTRING, {{0, 0}, {kNan, kNan}, {1, 1}}),
  };
  const std::vector<bool> are_places = {true, true, false, false, true, false};
  const auto type = duckdb::LogicalType::GEOGRAPHY();
  duckdb::Vector result{type, shapes.size()};
  size_t errors = 0;
  ASSERT_FALSE(irs::geo::OntoGlobe(Blobs(type, shapes), shapes.size(), result,
                                   [&](std::string_view error) {
                                     EXPECT_EQ(error, irs::geo::kOnlyFinite);
                                     ++errors;
                                   }));
  EXPECT_EQ(errors, 3);
  for (size_t i = 0; i != shapes.size(); ++i) {
    EXPECT_EQ(!result.GetValue(i).IsNull(), are_places[i]) << "row " << i;
  }
}

TEST(GeographyTests, CoordinatesWrapOntoTheGlobe) {
  const auto line = [](const Line& vertices) {
    return Wkb(GeometryType::LINESTRING, vertices);
  };
  const std::vector<std::string> on_the_globe = {
    line({{180, 90}, {-180, -90}}),
    line({{1, 2}, {3, 4}}),
  };
  const std::vector<std::string> beyond = {
    on_the_globe[0],
    line({{181, 0}, {-181, 0}, {540, 0}, {-540, 0}}),
    line({{0, 91}, {0, -91}, {0, 270}, {10, 361}}),
    on_the_globe[1],
  };
  const std::vector<std::string> wrapped = {
    on_the_globe[0],
    line({{-179, 0}, {179, 0}, {180, 0}, {180, 0}}),
    line({{0, 89}, {0, -89}, {0, -90}, {10, 1}}),
    on_the_globe[1],
  };
  const auto type = duckdb::LogicalType::GEOGRAPHY();
  for (const auto& [from, to] : {std::pair{&on_the_globe, &on_the_globe},
                                 std::pair{&beyond, &wrapped}}) {
    for (const bool shredded : {false, true}) {
      auto rows = Blobs(type, *from);
      if (shredded) {
        irs::geo::ShredVector(rows, from->size());
        ASSERT_EQ(rows.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
      }
      duckdb::Vector result{type, from->size()};
      ASSERT_TRUE(irs::geo::OntoGlobe(rows, from->size(), result,
                                      [](std::string_view) { FAIL(); }));
      const auto expected = Blobs(type, *to);
      for (size_t i = 0; i != to->size(); ++i) {
        EXPECT_EQ(duckdb::StringValue::Get(result.GetValue(i)),
                  duckdb::StringValue::Get(expected.GetValue(i)))
          << "row " << i;
      }
    }
  }
}

}  // namespace
