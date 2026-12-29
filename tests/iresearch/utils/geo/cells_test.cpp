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
#include <absl/strings/str_join.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <numbers>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::geo::Box;
using irs::geo::Extent;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::PlaneCells;
using irs::geo::Point;
using irs::geo::StoredCells;
using Space = StoredCells::Space;

using Random = std::mt19937_64;

double Uniform(Random& random, double low, double high) {
  return std::uniform_real_distribution<double>{low, high}(random);
}

int Between(Random& random, int low, int high) {
  return std::uniform_int_distribution<int>{low, high}(random);
}

irs::geo::CellOptions Options(int max_cells = 20, int level_mod = 1,
                              bool for_space = false) {
  irs::geo::CellOptions options;
  options.set_max_cells(max_cells);
  options.set_min_level(4);
  options.set_max_level(23);
  options.set_level_mod(level_mod);
  options.set_optimize_for_space(for_space);
  return options;
}

class Shapes {
 public:
  explicit Shapes(const std::vector<std::string>& texts)
    : _vector{duckdb::LogicalType::GEOMETRY(), texts.size()} {
    auto* rows = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(_vector);
    auto& heap = duckdb::StringVector::GetStringHeap(_vector);
    for (size_t row = 0; row != texts.size(); ++row) {
      std::string error;
      EXPECT_TRUE(duckdb::Geometry::TryFromString(
        duckdb::string_t::Unsafe(texts[row]), rows[row], heap, error))
        << texts[row] << ": " << error;
    }
    duckdb::FlatVector::SetSize(_vector, texts.size());
    _rows.emplace(_vector);
  }

  GeometryRow At(size_t row) const { return {*_rows, row}; }

 private:
  duckdb::Vector _vector;
  std::optional<GeometryRows> _rows;
};

std::string Coordinates(const std::vector<Point>& points) {
  return absl::StrJoin(points, ",", [](std::string* out, const Point& point) {
    absl::StrAppend(out, absl::StrFormat("%.17g %.17g", point.x, point.y));
  });
}

std::string RandomShape(Random& random, const Point& middle, double size) {
  const auto near = [&] {
    return Point{middle.x + Uniform(random, -size, size),
                 middle.y + Uniform(random, -size, size)};
  };
  switch (Between(random, 0, 3)) {
    case 0:
      return absl::StrCat("POINT(", Coordinates({near()}), ")");
    case 1:
      return absl::StrCat("LINESTRING(", Coordinates({near(), near(), near()}),
                          ")");
    case 2:
      return absl::StrCat("MULTIPOINT(", Coordinates({near(), near()}), ")");
    default: {
      std::vector<Point> ring;
      const auto corners = Between(random, 3, 9);
      for (int at = 0; at != corners; ++at) {
        const auto angle = 2 * std::numbers::pi * at / corners;
        const auto reach = Uniform(random, size / 4, size);
        ring.push_back({middle.x + reach * std::cos(angle),
                        middle.y + reach * std::sin(angle)});
      }
      ring.push_back(ring.front());
      return absl::StrCat("POLYGON((", Coordinates(ring), "))");
    }
  }
}

std::set<std::string> StoredTerms(StoredCells& cells, const GeometryRow& row) {
  std::set<std::string> terms;
  cells.ForEachTerm(cells.Read(row), [&](std::string_view term) {
    terms.insert(std::string{term});
  });
  return terms;
}

bool Meet(const std::set<std::string>& stored,
          const std::vector<std::string>& wanted) {
  return absl::c_any_of(
    wanted, [&](const std::string& term) { return stored.contains(term); });
}

struct Counts {
  size_t matches = 0;
  size_t candidates = 0;
  size_t missed = 0;
};

Counts Compare(
  const irs::geo::CellOptions& options, Space space, const Shapes& shapes,
  size_t stored_count, size_t wanted_count,
  const std::function<std::vector<std::string>(const GeometryRow&)>& wanted,
  const std::function<bool(const GeometryRow&, const GeometryRow&)>& matches) {
  StoredCells cells{options, space};
  std::vector<std::set<std::string>> stored;
  for (size_t row = 0; row != stored_count; ++row) {
    stored.push_back(StoredTerms(cells, shapes.At(row)));
  }
  Counts counts;
  for (size_t at = stored_count; at != stored_count + wanted_count; ++at) {
    const auto terms = wanted(shapes.At(at));
    for (size_t row = 0; row != stored_count; ++row) {
      const bool match = matches(shapes.At(row), shapes.At(at));
      const bool candidate = Meet(stored[row], terms);
      counts.matches += match;
      counts.candidates += candidate;
      counts.missed += match && !candidate;
    }
  }
  return counts;
}

TEST(CellsTest, CellsOfThePlaneTile) {
  Random random{1};
  for (const auto size : {0.7, 100.0, 9000.0, 5e5, 5e7, 3e11, 1e300}) {
    for (int i = 0; i != 2000; ++i) {
      const Point point{Uniform(random, -size, size),
                        Uniform(random, -size, size)};
      const auto scale = PlaneCells::ScaleOf(Box::Of(point, point));
      const auto leaf = PlaneCells::At(scale, point);
      for (int level = 0; level <= S2CellId::kMaxLevel; ++level) {
        const auto cell = leaf.parent(level);
        const auto box = PlaneCells::BoxOf(cell);
        ASSERT_TRUE(box.Covers(point)) << point.x << " " << point.y;
        if (level != 0) {
          ASSERT_TRUE(PlaneCells::BoxOf(cell.parent(level - 1)).Covers(box));
        }
      }
    }
  }
}

TEST(CellsTest, EveryScaleHasFineCells) {
  const auto width = [](const Point& point) {
    const auto scale = PlaneCells::ScaleOf(Box::Of(point, point));
    const auto box = PlaneCells::BoxOf(PlaneCells::At(scale, point).parent(23));
    return box.high.x - box.low.x;
  };
  EXPECT_LT(width({0.5, 0.25}), 1e-6);
  EXPECT_LT(width({13.4, 52.5}), 1e-4);
  EXPECT_LT(width({1024, 768}), 1e-2);
  EXPECT_LT(width({391390, 581785}), 1);
  EXPECT_LT(width({391390, 5817855}), 20);
}

TEST(CellsTest, NothingOnThePlaneIsMissed) {
  constexpr size_t kStored = 400;
  constexpr size_t kWanted = 40;
  Random random{2};
  irs::geo::Relate relate;
  irs::geo::PlaneDistance distances;
  for (const auto& [middle, spread, size] :
       {std::tuple{Point{0, 0}, 1.0, 0.1},
        std::tuple{Point{13.4, 52.5}, 1.0, 0.05},
        std::tuple{Point{0, 51.5}, 0.5, 0.01},
        std::tuple{Point{179, -89}, 2.0, 1.0},
        std::tuple{Point{250, 250}, 20.0, 9.0},
        std::tuple{Point{391390, 5817855}, 2000.0, 150.0},
        std::tuple{Point{-1, 1048570}, 60.0, 9.0},
        std::tuple{Point{6.7e7, 0}, 5e6, 1e6},
        std::tuple{Point{0, 0}, 1e13, 1e12}}) {
    std::vector<std::string> texts;
    for (size_t at = 0; at != kStored + kWanted; ++at) {
      const auto own = size * std::pow(10, Uniform(random, -2, 1));
      texts.push_back(RandomShape(random,
                                  {middle.x + Uniform(random, -spread, spread),
                                   middle.y + Uniform(random, -spread, spread)},
                                  own));
    }
    const Shapes shapes{texts};
    for (const auto& options :
         {Options(), Options(4), Options(20, 3), Options(8, 2, true)}) {
      for (const double distance : {0.0, size}) {
        const auto close = Compare(
          options, Space::Plane, shapes, kStored, kWanted,
          [&](const GeometryRow& row) {
            return TermsOnPlane(options, row, Extent::Shape, distance);
          },
          [&](const GeometryRow& left, const GeometryRow& right) {
            return distances.Within(irs::geo::PlaneShape{left},
                                    irs::geo::PlaneShape{right}, distance);
          });
        EXPECT_EQ(close.missed, 0) << middle.x << " " << middle.y;
        EXPECT_GT(close.matches, 0);
        if (spread < 1e12) {
          EXPECT_LT(close.candidates, 9 * close.matches + kStored);
        }
      }
      const auto boxes = Compare(
        options, Space::Plane, shapes, kStored, kWanted,
        [&](const GeometryRow& row) {
          return TermsOnPlane(options, row, Extent::Box, 0);
        },
        [&](const GeometryRow& left, const GeometryRow& right) {
          return irs::geo::PlaneShape{left}.Bounds().Meets(
            irs::geo::PlaneShape{right}.Bounds());
        });
      EXPECT_EQ(boxes.missed, 0) << middle.x << " " << middle.y;
    }
  }
}

TEST(CellsTest, HalfPlanesTakeWhatReachesThem) {
  Random random{5};
  std::vector<std::string> texts;
  constexpr size_t kStored = 300;
  constexpr size_t kWanted = 20;
  for (size_t at = 0; at != kStored + kWanted; ++at) {
    texts.push_back(RandomShape(
      random, {Uniform(random, -500, 500), Uniform(random, -500, 500)}, 40));
  }
  const Shapes shapes{texts};
  const auto options = Options();
  const auto expect = [&](Extent extent, auto&& matches) {
    const auto counts = Compare(
      options, Space::Plane, shapes, kStored, kWanted,
      [&](const GeometryRow& row) {
        return TermsOnPlane(options, row, extent, 0);
      },
      [&](const GeometryRow& left, const GeometryRow& right) {
        return matches(irs::geo::PlaneShape{left}.Bounds(),
                       irs::geo::PlaneShape{right}.Bounds());
      });
    EXPECT_EQ(counts.missed, 0);
    EXPECT_GT(counts.matches, 0);
    EXPECT_LT(counts.candidates, kStored * kWanted);
  };
  expect(Extent::Left, [](const Box& own, const Box& wanted) {
    return own.low.x <= wanted.high.x;
  });
  expect(Extent::Right, [](const Box& own, const Box& wanted) {
    return own.high.x >= wanted.low.x;
  });
  expect(Extent::Below, [](const Box& own, const Box& wanted) {
    return own.low.y <= wanted.high.y;
  });
  expect(Extent::Above, [](const Box& own, const Box& wanted) {
    return own.high.y >= wanted.low.y;
  });
}

TEST(CellsTest, NothingOnTheGlobeIsMissed) {
  constexpr size_t kStored = 300;
  constexpr size_t kWanted = 30;
  Random random{3};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  irs::geo::GlobeDistance distances;
  for (const auto& [middle, spread, size, distance] :
       {std::tuple{Point{13.4, 52.5}, 1.0, 0.05, 2e3},
        std::tuple{Point{180, 10}, 3.0, 0.5, 1e4},
        std::tuple{Point{0, 88}, 1.9, 0.5, 1e5},
        std::tuple{Point{0, 0}, 80.0, 9.0, 1e6}}) {
    std::vector<std::string> texts;
    for (size_t at = 0; at != kStored + kWanted; ++at) {
      const Point own{
        std::remainder(middle.x + Uniform(random, -spread, spread), 360),
        middle.y + Uniform(random, -spread, spread)};
      texts.push_back(RandomShape(random, own, size));
    }
    const Shapes shapes{texts};
    const auto options = Options();
    const auto expect = [&](Space space, Extent extent, auto&& wanted,
                            auto&& matches) {
      const auto counts =
        Compare(options, space, shapes, kStored, kWanted, wanted, matches);
      EXPECT_EQ(counts.missed, 0)
        << middle.x << " " << middle.y << " " << static_cast<int>(extent);
      EXPECT_GT(counts.matches, 0);
      if (space == Space::Globe) {
        EXPECT_LT(counts.candidates, 9 * counts.matches + kStored);
      }
    };
    irs::geo::GlobeShape left;
    irs::geo::GlobeShape right;
    for (const auto within : {irs::geo::Globe::kTouching, distance}) {
      for (const bool use_spheroid : {false, true}) {
        const auto reach = globe.ReachOf(within, use_spheroid);
        const auto is_near = [&](const GeometryRow& left_row,
                                 const GeometryRow& right_row) {
          left.Read(left_row);
          right.Read(right_row);
          return distances.Within(globe, left, right, within, use_spheroid);
        };
        expect(
          Space::Globe, Extent::Shape,
          [&](const GeometryRow& row) {
            return TermsOnGlobe(options, row, Extent::Shape, reach);
          },
          is_near);
        expect(
          Space::Plane, Extent::Shape,
          [&](const GeometryRow& row) {
            return TermsOnMapOfGlobe(options, row, Extent::Shape, reach);
          },
          is_near);
      }
    }
    const auto reach = globe.ReachOf(distance, true);
    const auto centroids_are_near = [&](const GeometryRow& left_row,
                                        const GeometryRow& right_row) {
      left.Read(left_row);
      right.Read(right_row);
      return globe.Distance(*irs::geo::CentroidOnGlobe(left),
                            *irs::geo::CentroidOnGlobe(right),
                            /*use_spheroid=*/false) <= distance;
    };
    expect(
      Space::Globe, Extent::Centroid,
      [&](const GeometryRow& row) {
        return TermsOnGlobe(options, row, Extent::Centroid, reach);
      },
      centroids_are_near);
    expect(
      Space::Plane, Extent::Centroid,
      [&](const GeometryRow& row) {
        return TermsOnMapOfGlobe(options, row, Extent::Centroid, reach);
      },
      centroids_are_near);
  }
}

TEST(CellsTest, ShapesWithoutCells) {
  const Shapes shapes{{"POINT EMPTY", "POINT(NaN 1)",
                       "LINESTRING(0 0, NaN NaN)", "LINESTRING(0 0, inf 1)",
                       "POINT(1 2)", "MULTIPOINT(1 2)",
                       "GEOMETRYCOLLECTION EMPTY"}};
  const auto options = Options();
  using Kind = StoredCells::Kind;
  for (const auto space : {Space::Plane, Space::Globe}) {
    StoredCells cells{options, space};
    EXPECT_EQ(cells.Read(shapes.At(0)), Kind::Nothing);
    EXPECT_EQ(cells.Read(shapes.At(1)), Kind::Anywhere);
    EXPECT_EQ(cells.Read(shapes.At(2)), Kind::Anywhere);
    EXPECT_EQ(cells.Read(shapes.At(3)), Kind::Anywhere);
    EXPECT_EQ(cells.Read(shapes.At(4)), Kind::Point);
    EXPECT_EQ(cells.Read(shapes.At(5)), Kind::Point);
    EXPECT_EQ(cells.Read(shapes.At(6)), Kind::Nothing);
    EXPECT_EQ(StoredTerms(cells, shapes.At(6)),
              std::set<std::string>{std::string{StoredCells::kNothingTerm}});
  }
  const auto reach = S1ChordAngle::Radians(0.1);
  for (const size_t row : {0, 1, 2, 3, 6}) {
    const auto shape = shapes.At(row);
    EXPECT_TRUE(TermsOnPlane(options, shape, Extent::Shape, 0).empty());
    EXPECT_TRUE(TermsOnPlane(options, shape, Extent::Left, 0).empty());
    EXPECT_TRUE(TermsOnGlobe(options, shape, Extent::Shape, reach).empty());
    EXPECT_TRUE(
      TermsOnMapOfGlobe(options, shape, Extent::Centroid, reach).empty());
  }
  StoredCells cells{options, Space::Plane};
  EXPECT_TRUE(Meet(StoredTerms(cells, shapes.At(1)),
                   TermsOnPlane(options, shapes.At(4), Extent::Shape, 0)));
}

TEST(CellsTest, WideShapesOfAMapAreMarked) {
  const Shapes shapes{{"POINT(1 2)", "LINESTRING(0 0, 0.4 0.4)",
                       "LINESTRING(0 0, 1 0)", "POINT(190 0)", "POINT(0 89)",
                       "POLYGON((0 0, 0.1 0, 0.1 0.1, 0 0))",
                       "POLYGON((0 0, 1 0, 1 1, 0 0))"}};
  StoredCells cells{Options(), Space::Plane};
  const auto has = [&](size_t row, std::string_view term) {
    return StoredTerms(cells, shapes.At(row)).contains(std::string{term});
  };
  for (const auto& [row, wide, area] :
       {std::tuple{0, false, false}, std::tuple{1, false, false},
        std::tuple{2, true, false}, std::tuple{3, true, false},
        std::tuple{4, true, false}, std::tuple{5, false, true},
        std::tuple{6, true, false}}) {
    EXPECT_EQ(has(row, StoredCells::kWideTerm), wide) << row;
    EXPECT_EQ(has(row, StoredCells::kAreaTerm), area) << row;
  }
}

}  // namespace
