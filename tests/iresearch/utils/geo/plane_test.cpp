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

#include <array>
#include <bitset>
#include <cmath>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/dissolve.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/simplify.hpp"
#include "iresearch/utils/geo/validity.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::GeometryType;
using duckdb::VertexType;
using irs::geo::Location;
using irs::geo::OverlayKind;
using irs::geo::PartOrder;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::Point;

constexpr int kSide = 8;
constexpr double kHalfCell = 0.5;

using Cells = std::bitset<size_t{2} * kSide * kSide>;
using Random = std::mt19937_64;

int Between(Random& random, int low, int high) {
  return std::uniform_int_distribution<int>{low, high}(random);
}

double Uniform(Random& random, double low, double high) {
  return std::uniform_real_distribution<double>{low, high}(random);
}

struct Placement {
  static Placement Turned(double angle, double scale, const Point& origin) {
    const auto x = scale * std::cos(angle);
    const auto y = scale * std::sin(angle);
    return {x, -y, y, x, origin};
  }

  Point operator()(double x, double y) const {
    return {origin.x + xx * x + xy * y, origin.y + yx * x + yy * y};
  }

  double AreaOfCell() const { return kHalfCell * std::abs(xx * yy - xy * yx); }

  double xx = 1;
  double xy = 0;
  double yx = 0;
  double yy = 1;
  Point origin{0, 0};
};

void AddPolygon(PlaneShape& shape, std::span<const Point> ring) {
  shape.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
  shape.Part(irs::geo::VerticesOf(ring));
  shape.End();
}

void AddLine(PlaneShape& shape, std::span<const Point> line) {
  shape.Begin({GeometryType::LINESTRING, VertexType::XY}, 1);
  shape.Part(irs::geo::VerticesOf(line));
  shape.End();
}

enum class Piece : uint8_t {
  Box,
  BelowDiagonal,
  AboveDiagonal,
};

struct Mosaic {
  void Add(Random& random, const Placement& place) {
    Add(random, static_cast<Piece>(Between(random, 0, 2)), place, 0);
  }

  void Add(Random& random, Piece piece, const Placement& place, double noise) {
    const bool is_box = piece == Piece::Box;
    const bool is_below = piece == Piece::BelowDiagonal;
    const auto width = Between(random, 1, 4);
    const auto height = is_box ? Between(random, 1, 4) : width;
    const auto left = Between(random, 0, kSide - width);
    const auto low = Between(random, 0, kSide - height);
    std::vector<Point> ring;
    const auto corner = [&](int x, int y) {
      ring.push_back(place(left + x + Uniform(random, -noise, noise),
                           low + y + Uniform(random, -noise, noise)));
    };
    corner(0, 0);
    if (is_box || is_below) {
      corner(width, 0);
    }
    corner(width, height);
    if (!is_below) {
      corner(0, height);
    }
    if (Between(random, 0, 1) != 0) {
      absl::c_reverse(ring);
    }
    ring.push_back(ring.front());
    AddPolygon(shape, ring);
    for (int y = 0; y != height; ++y) {
      for (int x = 0; x != width; ++x) {
        const auto cell = 2 * ((low + y) * kSide + left + x);
        if (is_box || (is_below ? y <= x : y > x)) {
          cells.set(cell);
        }
        if (is_box || (is_below ? y < x : y >= x)) {
          cells.set(cell + 1);
        }
      }
    }
  }

  PlaneShape shape;
  Cells cells;
};

std::string Show(const PlaneShape& shape) {
  std::string text;
  for (const auto& run : shape.Runs()) {
    absl::StrAppend(&text, magic_enum::enum_name(run.role), "(");
    for (auto at = run.first; at != run.first + run.size; ++at) {
      absl::StrAppendFormat(&text, "%s%.17g %.17g", at == run.first ? "" : ",",
                            shape.At(at).x, shape.At(at).y);
    }
    absl::StrAppend(&text, ") ");
  }
  return text;
}

PlaneShape ShapeOf(const PlaneResult& result) {
  PlaneShape shape;
  result.Write(shape, PartOrder::AreasLinesPoints);
  return shape;
}

bool IsValid(const PlaneShape& shape) {
  return !irs::geo::Validity{}.Check(shape);
}

void ExpectCells(const PlaneResult& result, const Cells& cells,
                 const Placement& place, double slack) {
  PlaneShape shape;
  result.WritePolygons(shape, irs::geo::Grouping::Many);
  EXPECT_TRUE(IsValid(shape)) << Show(shape);
  EXPECT_NEAR(result.Area(), cells.count() * place.AreaOfCell(), slack)
    << Show(shape);
  for (int cell = 0; cell != 2 * kSide * kSide; ++cell) {
    const bool above = cell % 2 != 0;
    const auto x = cell / 2 % kSide + (above ? 1.0 : 2.0) / 3;
    const auto y = cell / 2 / kSide + (above ? 2.0 : 1.0) / 3;
    const auto expected = cells[cell] ? Location::Interior : Location::Exterior;
    ASSERT_EQ(shape.Locate(place(x, y)), expected)
      << x << " " << y << " in " << Show(shape);
  }
}

Cells Combine(OverlayKind kind, const Cells& left, const Cells& right) {
  switch (kind) {
    case OverlayKind::Intersection:
      return left & right;
    case OverlayKind::Union:
      return left | right;
    case OverlayKind::Difference:
      return left & ~right;
    case OverlayKind::SymmetricDifference:
      return left ^ right;
  }
}

std::vector<Placement> Placements(Random& random) {
  return {
    {},
    Placement::Turned(Uniform(random, 0, 7), 1, {0, 0}),
    Placement::Turned(Uniform(random, 0, 7), Uniform(random, 0.001, 1000),
                      {Uniform(random, -1e6, 1e6), Uniform(random, -1e6, 1e6)}),
  };
}

double SlackOf(const Placement& place) {
  const auto size = kSide * std::hypot(place.xx, place.yx);
  const auto far =
    std::max({size, std::abs(place.origin.x), std::abs(place.origin.y)});
  return 1e-9 * size * far;
}

TEST(PlaneTest, SidesOfAnySize) {
  Random random{17};
  const auto scaled = [](const Point& point, int by) {
    return Point{std::scalbn(point.x, by), std::scalbn(point.y, by)};
  };
  for (int round = 0; round != 2000; ++round) {
    const Point from{Uniform(random, -1, 1), Uniform(random, -1, 1)};
    const Point to{Uniform(random, -1, 1), Uniform(random, -1, 1)};
    const auto part = Uniform(random, -1, 2);
    Point near{from.x + part * (to.x - from.x),
               from.y + part * (to.y - from.y)};
    const auto side = irs::geo::Side(from, to, near);
    EXPECT_EQ(irs::geo::Side(to, from, near), -side);
    for (const int by : {-900, -600, -300, 300, 600, 1000}) {
      EXPECT_EQ(
        irs::geo::Side(scaled(from, by), scaled(to, by), scaled(near, by)),
        side)
        << by;
    }
  }
}

TEST(PlaneTest, SidesOfMixedSizes) {
  constexpr double kLeast = 5e-324;
  constexpr double kMost = 1.7976931348623157e308;
  const Point low{-kMost, -kMost};
  const Point high{kMost, kMost};
  EXPECT_EQ(irs::geo::Side(low, high, {0, 0}), 0);
  EXPECT_EQ(irs::geo::Side(low, high, {1e-300, 1e-300}), 0);
  EXPECT_EQ(irs::geo::Side(low, high, {0, kLeast}), 1);
  EXPECT_EQ(irs::geo::Side(low, high, {kLeast, 0}), -1);
  EXPECT_EQ(irs::geo::Side({0, 0}, {kLeast, kLeast}, {1e300, 1e300}), 0);
  EXPECT_EQ(irs::geo::Side({0, 0}, {kLeast, 2 * kLeast}, {1e300, 1e300}), -1);
  EXPECT_EQ(irs::geo::Side({0, 0}, {1, 0}, {5, kLeast}), 1);
  EXPECT_EQ(irs::geo::Side({0, 0}, {1e-170, 0}, {0, -1e-170}), -1);
}

TEST(PlaneTest, CrossingsStayInside) {
  const auto cross = [](const Point& from, const Point& to,
                        const Point& other_from, const Point& other_to) {
    const auto meeting = irs::geo::MeetingOf(from, to, other_from, other_to);
    EXPECT_EQ(meeting.count, 1);
    EXPECT_TRUE(meeting.proper);
    const auto point = meeting.points[0];
    EXPECT_TRUE(irs::geo::Box::Of(from, to).Covers(point));
    EXPECT_TRUE(irs::geo::Box::Of(other_from, other_to).Covers(point));
    return point;
  };
  for (const double size : {1e-300, 1e-200, 1e-100, 1.0, 1e100, 1e200, 1e308}) {
    const auto point =
      cross({-size, -size}, {size, size}, {-size, size}, {size, -size});
    EXPECT_EQ(point.x, 0);
    EXPECT_EQ(point.y, 0);
    const auto other =
      cross({0, 0}, {size, size}, {0, size / 2}, {size / 2, 0});
    EXPECT_DOUBLE_EQ(other.x, size / 4);
    EXPECT_DOUBLE_EQ(other.y, size / 4);
  }
  cross({1, 0}, {1, 1e-310}, {0.5, 5e-311}, {2, 5e-311});
}

TEST(PlaneTest, UnionsOfMosaics) {
  Random random{1};
  irs::geo::Dissolver dissolver;
  PlaneResult result;
  for (int round = 0; round != 300; ++round) {
    for (const auto& place : Placements(random)) {
      Mosaic mosaic;
      for (auto pieces = Between(random, 1, 40); pieces != 0; --pieces) {
        mosaic.Add(random, place);
      }
      ASSERT_TRUE(dissolver.Unite(mosaic.shape, 0, result))
        << Show(mosaic.shape);
      ExpectCells(result, mosaic.cells, place, SlackOf(place));
      ASSERT_FALSE(HasFailure()) << round;
    }
  }
}

TEST(PlaneTest, UnionsOnGrid) {
  Random random{2};
  irs::geo::Dissolver dissolver;
  PlaneResult result;
  for (int round = 0; round != 500; ++round) {
    Mosaic mosaic;
    for (auto pieces = Between(random, 1, 20); pieces != 0; --pieces) {
      mosaic.Add(random, Piece::Box, {}, 0.4);
    }
    ASSERT_TRUE(dissolver.Unite(mosaic.shape, 1, result)) << Show(mosaic.shape);
    ExpectCells(result, mosaic.cells, {}, 0);
    ASSERT_FALSE(HasFailure()) << round;
  }
}

TEST(PlaneTest, OverlaysOfMosaics) {
  Random random{3};
  irs::geo::Overlay overlay{"test"};
  PlaneResult result;
  for (int round = 0; round != 300; ++round) {
    for (const auto& place : Placements(random)) {
      std::array<Mosaic, 2> mosaics;
      std::array<PlaneShape, 2> shapes;
      for (size_t at = 0; at != 2; ++at) {
        for (auto pieces = Between(random, 1, 12); pieces != 0; --pieces) {
          mosaics[at].Add(random, place);
        }
        overlay.UniteAreas(mosaics[at].shape, 0, result);
        shapes[at] = ShapeOf(result);
      }
      for (const auto kind : magic_enum::enum_values<OverlayKind>()) {
        SCOPED_TRACE(absl::StrCat(magic_enum::enum_name(kind), " of ",
                                  Show(shapes[0]), " and ", Show(shapes[1])));
        overlay.ComputePair(kind, shapes[0], shapes[1], 0, result);
        ExpectCells(result, Combine(kind, mosaics[0].cells, mosaics[1].cells),
                    place, SlackOf(place));
        ASSERT_FALSE(HasFailure()) << round;
      }
    }
  }
}

TEST(PlaneTest, OverlaysOfAlmostEqualShapes) {
  Random random{4};
  irs::geo::Overlay overlay{"test"};
  PlaneResult result;
  for (int round = 0; round != 300; ++round) {
    Mosaic mosaic;
    Mosaic turned;
    const auto angle = Uniform(random, 0, 7);
    const auto seed = random();
    const auto off = std::pow(10, Uniform(random, -17, -3));
    const auto place = Placement::Turned(angle, 1, {0, 0});
    const auto other = Placement::Turned(angle + off, 1, {off, -off});
    for (const auto pieces = Between(random, 1, 10);
         auto* target : {&mosaic, &turned}) {
      Random same{seed};
      for (int piece = 0; piece != pieces; ++piece) {
        target->Add(same, target == &mosaic ? place : other);
      }
    }
    overlay.UniteAreas(mosaic.shape, 0, result);
    const auto left = ShapeOf(result);
    overlay.UniteAreas(turned.shape, 0, result);
    const auto right = ShapeOf(result);
    const auto area = mosaic.cells.count() * kHalfCell;
    const auto slack = 1e-9 + 100 * kSide * off;
    for (const auto kind : magic_enum::enum_values<OverlayKind>()) {
      overlay.ComputePair(kind, left, right, 0, result);
      PlaneShape shape;
      result.WritePolygons(shape, irs::geo::Grouping::Many);
      EXPECT_TRUE(IsValid(shape)) << Show(shape);
      const bool has_most =
        kind == OverlayKind::Intersection || kind == OverlayKind::Union;
      EXPECT_NEAR(result.Area(), has_most ? area : 0, slack)
        << magic_enum::enum_name(kind) << " of " << Show(left) << " and "
        << Show(right);
    }
    ASSERT_FALSE(HasFailure()) << round;
  }
}

TEST(PlaneTest, BuffersOfMosaics) {
  Random random{5};
  irs::geo::Overlay overlay{"test"};
  irs::geo::Buffer buffer;
  irs::geo::PlaneDistance distances;
  PlaneResult result;
  for (int round = 0; round != 300; ++round) {
    const auto place = Placement::Turned(Uniform(random, 0, 7), 1, {0, 0});
    Mosaic mosaic;
    for (auto pieces = Between(random, 1, 10); pieces != 0; --pieces) {
      mosaic.Add(random, place);
    }
    overlay.UniteAreas(mosaic.shape, 0, result);
    const auto shape = ShapeOf(result);
    const auto radius = Uniform(random, 0.01, 3);
    constexpr double kFlattest = 0.98;
    buffer.Compute(shape, radius, {}, result);
    const auto grown = ShapeOf(result);
    EXPECT_TRUE(IsValid(grown)) << Show(grown);
    for (uint32_t at = 0; at != grown.VertexCount(); ++at) {
      PlaneShape vertex;
      const auto point = grown.At(at);
      vertex.Begin({GeometryType::POINT, VertexType::XY}, 1);
      vertex.Part(irs::geo::VerticesOf(std::span{&point, 1}));
      vertex.End();
      const auto gap = distances.Between(shape, vertex).distance;
      EXPECT_LE(gap, radius * (1 + 1e-9)) << Show(shape);
      EXPECT_GE(gap, radius * kFlattest) << Show(shape);
    }
    for (int cell = 0; cell != 2 * kSide * kSide; ++cell) {
      const bool above = cell % 2 != 0;
      const auto center = place(cell / 2 % kSide + (above ? 1.0 : 2.0) / 3,
                                cell / 2 / kSide + (above ? 2.0 : 1.0) / 3);
      if (mosaic.cells[cell]) {
        EXPECT_EQ(grown.Locate(center), Location::Interior) << Show(shape);
      }
    }
    buffer.Compute(shape, -radius, {}, result);
    const auto shrunk = ShapeOf(result);
    EXPECT_TRUE(IsValid(shrunk)) << Show(shrunk);
    EXPECT_LT(shrunk.Area(), shape.Area());
    overlay.ComputePair(OverlayKind::Difference, shrunk, shape, 0, result);
    EXPECT_NEAR(result.Area(), 0, 1e-9) << Show(shape);
    ASSERT_FALSE(HasFailure()) << round << " " << radius;
  }
}

bool AreApart(const Point& from, const Point& to, const Point& other_from,
              const Point& other_to) {
  return irs::geo::MeetingOf(from, to, other_from, other_to).count == 0;
}

bool IsSimpleRing(std::span<const Point> ring) {
  const auto edges = ring.size() - 1;
  for (size_t left = 0; left != edges; ++left) {
    if (ring[left] == ring[left + 1]) {
      return false;
    }
    for (size_t right = left + 1; right != edges; ++right) {
      const auto meeting = irs::geo::MeetingOf(ring[left], ring[left + 1],
                                               ring[right], ring[right + 1]);
      const bool follows = right == left + 1;
      const bool closes = left == 0 && right == edges - 1;
      if (!follows && !closes) {
        if (meeting.count != 0) {
          return false;
        }
      } else if (meeting.count > 1 || edges < 3) {
        return false;
      }
    }
  }
  return true;
}

TEST(PlaneTest, ValidityOfRings) {
  Random random{6};
  irs::geo::Validity validity;
  int valid = 0;
  constexpr int kRounds = 200000;
  for (int round = 0; round != kRounds; ++round) {
    std::vector<Point> ring;
    const auto size = Between(random, 3, 7);
    while (static_cast<int>(ring.size()) != size) {
      const Point point{static_cast<double>(Between(random, 0, 4)),
                        static_cast<double>(Between(random, 0, 4))};
      if (ring.empty() || ring.back() != point) {
        ring.push_back(point);
      }
    }
    if (ring.back() != ring.front()) {
      ring.push_back(ring.front());
    }
    const bool expected = ring.size() > 3 && IsSimpleRing(ring);
    valid += expected;
    PlaneShape shape;
    AddPolygon(shape, ring);
    ASSERT_EQ(!validity.Check(shape), expected) << Show(shape);
  }
  EXPECT_GT(valid, kRounds / 20);
}

TEST(PlaneTest, PiecesMeetAtEndsOnly) {
  Random random{7};
  irs::geo::Noder noder;
  for (int round = 0; round != 500; ++round) {
    const auto place = Placement::Turned(Uniform(random, 0, 7), 1, {0, 0});
    irs::geo::LineSet lines;
    lines.Clear(false);
    for (auto count = Between(random, 2, 12); count != 0; --count) {
      std::vector<Point> line;
      while (line.size() < 2) {
        const auto point = place(Between(random, 0, 5), Between(random, 0, 5));
        if (line.empty() || line.back() != point) {
          line.push_back(point);
        }
      }
      for (const auto& point : line) {
        lines.Add(point, 0);
      }
      lines.Close({});
    }
    for (const auto kind :
         {irs::geo::Noding::Kind::Snapped, irs::geo::Noding::Kind::Grid}) {
      irs::geo::LineSet pieces;
      auto from = lines;
      ASSERT_TRUE(noder.Split(from, {.kind = kind, .size = 1e-9}, pieces));
      std::vector<std::array<Point, 2>> edges;
      for (const auto& piece : pieces.Lines()) {
        for (auto at = piece.first; at != piece.Last(); ++at) {
          edges.push_back({pieces.At(at), pieces.At(at + 1)});
        }
      }
      for (size_t left = 0; left != edges.size(); ++left) {
        for (size_t right = left + 1; right != edges.size(); ++right) {
          const auto& [from_left, to_left] = edges[left];
          const auto& [from_right, to_right] = edges[right];
          const bool share_end = from_left == from_right ||
                                 from_left == to_right ||
                                 to_left == from_right || to_left == to_right;
          EXPECT_TRUE(share_end ||
                      AreApart(from_left, to_left, from_right, to_right))
            << from_left.x << " " << from_left.y << "," << to_left.x << " "
            << to_left.y << " and " << from_right.x << " " << from_right.y
            << "," << to_right.x << " " << to_right.y;
        }
      }
      ASSERT_FALSE(HasFailure()) << round;
    }
  }
}

TEST(PlaneTest, HullsHoldTheirPoints) {
  Random random{8};
  irs::geo::ConvexHull convex_hull;
  for (int round = 0; round != 2000; ++round) {
    PlaneShape shape;
    std::vector<Point> points;
    const auto spread = Between(random, 1, 12);
    for (auto count = Between(random, 1, 200); count != 0; --count) {
      points.push_back({static_cast<double>(Between(random, 0, spread)),
                        static_cast<double>(Between(random, 0, spread))});
    }
    shape.Begin({GeometryType::MULTIPOINT, VertexType::XY},
                static_cast<uint32_t>(points.size()));
    shape.Part(irs::geo::VerticesOf(points));
    shape.End();
    const auto hull = convex_hull.Compute(shape);
    ASSERT_FALSE(hull.empty());
    for (const auto& vertex : hull) {
      EXPECT_TRUE(absl::c_linear_search(points, vertex.at));
    }
    if (hull.size() < 4) {
      ASSERT_LT(hull.size(), 3);
      for (const auto& point : points) {
        EXPECT_EQ(
          (irs::geo::EdgeFoot{point, hull.front().at, hull.back().at}.Gap()),
          0);
      }
      continue;
    }
    EXPECT_EQ(hull.front().at, hull.back().at);
    for (size_t at = 0; at + 1 != hull.size(); ++at) {
      const auto& next = hull[at + 2 == hull.size() ? 1 : at + 2].at;
      EXPECT_LT(irs::geo::Side(hull[at].at, hull[at + 1].at, next), 0);
      for (const auto& point : points) {
        EXPECT_LE(irs::geo::Side(hull[at].at, hull[at + 1].at, point), 0);
      }
    }
    ASSERT_FALSE(HasFailure()) << Show(shape);
  }
}

TEST(PlaneTest, SimplifiedShapesStayValid) {
  Random random{9};
  irs::geo::Dissolver dissolver;
  irs::geo::TopologySimplifier simplifier;
  PlaneResult result;
  uint64_t dropped = 0;
  for (int round = 0; round != 3000; ++round) {
    const auto place = round % 2 == 0
                         ? Placement{}
                         : Placement::Turned(Uniform(random, 0, 7), 1, {0, 0});
    Mosaic mosaic;
    for (auto pieces = Between(random, 1, 30); pieces != 0; --pieces) {
      mosaic.Add(random, place);
    }
    ASSERT_TRUE(dissolver.Unite(mosaic.shape, 0, result));
    const auto shape = ShapeOf(result);
    std::vector<irs::geo::Path> paths;
    for (const auto& run : shape.Runs()) {
      paths.push_back({.first = run.first, .size = run.size, .is_ring = true});
    }
    simplifier.Simplify(shape.Xs(), shape.Ys(), paths, Uniform(random, 0, 5));
    const auto kept = simplifier.Kept();
    PlaneShape simplified;
    irs::geo::ForEachPolygon(
      shape.Runs(), [&](std::span<const irs::geo::Run> rings) {
        simplified.Begin({GeometryType::POLYGON, VertexType::XY},
                         static_cast<uint32_t>(rings.size()));
        for (const auto& run : rings) {
          std::vector<Point> ring;
          for (auto at = run.first; at != run.first + run.size; ++at) {
            if (kept[at] != 0) {
              ring.push_back(shape.At(at));
            } else {
              ++dropped;
            }
          }
          if (ring.front() != ring.back()) {
            ring.push_back(ring.front());
          }
          simplified.Part(irs::geo::VerticesOf(ring));
        }
        simplified.End();
        return true;
      });
    ASSERT_TRUE(IsValid(simplified))
      << Show(shape) << " as " << Show(simplified);
  }
  EXPECT_GT(dropped, 1000);
}

TEST(PlaneTest, LinesInMosaics) {
  Random random{10};
  irs::geo::Overlay overlay{"test"};
  PlaneResult result;
  for (int round = 0; round != 500; ++round) {
    Mosaic mosaic;
    for (auto pieces = Between(random, 1, 10); pieces != 0; --pieces) {
      mosaic.Add(random, {});
    }
    overlay.UniteAreas(mosaic.shape, 0, result);
    const auto area = ShapeOf(result);
    const auto row = Between(random, 0, kSide - 1) + 1.0 / 3;
    PlaneShape line;
    AddLine(line, std::array{Point{0, row}, Point{kSide, row}});
    double inside = 0;
    for (int x = 0; x != kSide; ++x) {
      const auto cell = 2 * (static_cast<int>(row) * kSide + x);
      inside += mosaic.cells[cell] * 2.0 / 3 + mosaic.cells[cell + 1] / 3.0;
    }
    const auto length = [&] {
      double total = 0;
      for (const auto& part : result.Lines().Lines()) {
        for (auto at = part.first; at != part.Last(); ++at) {
          total +=
            std::abs(result.Lines().At(at + 1).x - result.Lines().At(at).x);
        }
      }
      return total;
    };
    overlay.ComputePair(OverlayKind::Intersection, line, area, 0, result);
    EXPECT_NEAR(length(), inside, 1e-9) << Show(area);
    overlay.ComputePair(OverlayKind::Difference, line, area, 0, result);
    EXPECT_NEAR(length(), kSide - inside, 1e-9) << Show(area);
    ASSERT_FALSE(HasFailure()) << round << " " << row;
  }
}

}  // namespace
