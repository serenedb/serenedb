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
#include <s2/s2cell.h>
#include <s2/s2cell_union.h>
#include <s2/s2edge_distances.h>
#include <s2/s2region_coverer.h>
#include <s2/s2shape_index_region.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <map>
#include <numbers>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/cell_coverer.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::geo::Box;
using irs::geo::CellSearch;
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
  std::string Text(size_t row) const {
    return _vector.GetValue(row).ToString();
  }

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

class Dictionary {
 public:
  Dictionary(const irs::geo::CellOptions& options, Space space,
             const Shapes& shapes, size_t count) {
    StoredCells cells{options, space};
    for (size_t row = 0; row != count; ++row) {
      for (const auto& term : StoredTerms(cells, shapes.At(row))) {
        auto& posting = _terms[term];
        posting.rows.push_back(row);
        ++posting.docs_count;
      }
    }
  }

  std::set<size_t> Find(const CellSearch& search, bool points_only = false) {
    std::set<size_t> found;
    std::set<std::string> asked;
    const auto find = [&](std::string_view term) -> const Posting* {
      EXPECT_TRUE(asked.insert(std::string{term}).second);
      const auto entry = _terms.find(term);
      return entry == _terms.end() ? nullptr : &entry->second;
    };
    const auto take = [&](const Posting& posting) {
      found.insert(posting.rows.begin(), posting.rows.end());
    };
    for (const auto marker : search.Markers()) {
      if (const auto* posting = find(marker)) {
        take(*posting);
      }
    }
    search.Walk<Posting>(points_only, find, take);
    _asked = asked.size();
    return found;
  }

  size_t Asked() const { return _asked; }

 private:
  struct Posting {
    uint32_t docs_count = 0;
    std::vector<size_t> rows;
  };

  std::map<std::string, Posting, std::less<>> _terms;
  size_t _asked = 0;
};

constexpr size_t kMostUnsplit = 4 * 16;

struct Counts {
  size_t matches = 0;
  size_t candidates = 0;
  size_t missed = 0;
};

Counts Compare(
  const irs::geo::CellOptions& options, Space space, const Shapes& shapes,
  size_t stored_count, size_t wanted_count,
  const std::function<CellSearch::ptr(const GeometryRow&)>& wanted,
  const std::function<bool(const GeometryRow&, const GeometryRow&)>& matches) {
  Dictionary stored{options, space, shapes, stored_count};
  Counts counts;
  for (size_t at = stored_count; at != stored_count + wanted_count; ++at) {
    const auto search = wanted(shapes.At(at));
    if (!search) {
      ADD_FAILURE() << "no cells for shape " << at;
      continue;
    }
    const auto found = stored.Find(*search);
    counts.candidates += found.size();
    for (size_t row = 0; row != stored_count; ++row) {
      const bool match = matches(shapes.At(row), shapes.At(at));
      counts.matches += match;
      counts.missed += match && !found.contains(row);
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
            return CellSearch::OnPlane(options, row, Extent::Shape, distance);
          },
          [&](const GeometryRow& left, const GeometryRow& right) {
            return distances.Within(irs::geo::PlaneShape{left},
                                    irs::geo::PlaneShape{right}, distance);
          });
        EXPECT_EQ(close.missed, 0) << middle.x << " " << middle.y;
        EXPECT_GT(close.matches, 0);
        if (spread < 1e12) {
          EXPECT_LT(close.candidates,
                    9 * close.matches + kWanted * kMostUnsplit);
        }
      }
      const auto boxes = Compare(
        options, Space::Plane, shapes, kStored, kWanted,
        [&](const GeometryRow& row) {
          return CellSearch::OnPlane(options, row, Extent::Box, 0);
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
        return CellSearch::OnPlane(options, row, extent, 0);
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
        EXPECT_LT(counts.candidates,
                  9 * counts.matches + kWanted * kMostUnsplit);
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
            return CellSearch::OnGlobe(options, row, Extent::Shape, reach);
          },
          is_near);
        expect(
          Space::Plane, Extent::Shape,
          [&](const GeometryRow& row) {
            return CellSearch::OnMapOfGlobe(options, row, Extent::Shape, reach);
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
        return CellSearch::OnGlobe(options, row, Extent::Centroid, reach);
      },
      centroids_are_near);
    expect(
      Space::Plane, Extent::Centroid,
      [&](const GeometryRow& row) {
        return CellSearch::OnMapOfGlobe(options, row, Extent::Centroid, reach);
      },
      centroids_are_near);
  }
}

std::string RandomLargeShape(Random& random, const Point& middle, double size) {
  const auto ring = [&](const Point& center, double reach) {
    std::vector<Point> points;
    const auto corners = Between(random, 3, 40);
    for (int at = 0; at != corners; ++at) {
      const auto angle = 2 * std::numbers::pi * at / corners;
      const auto own = Uniform(random, reach / 2, reach);
      points.push_back(
        {center.x + own * std::cos(angle), center.y + own * std::sin(angle)});
    }
    points.push_back(points.front());
    return absl::StrCat("(", Coordinates(points), ")");
  };
  const auto near = [&] {
    return Point{middle.x + Uniform(random, -size, size),
                 middle.y + Uniform(random, -size, size)};
  };
  switch (Between(random, 0, 3)) {
    case 0: {
      std::vector<Point> points{near()};
      while (Between(random, 0, 20) != 0) {
        const auto last = points.back();
        points.push_back({last.x + Uniform(random, -size, size) / 5,
                          last.y + Uniform(random, -size, size) / 5});
      }
      points.push_back(near());
      return absl::StrCat("LINESTRING(", Coordinates(points), ")");
    }
    case 1:
      return absl::StrCat("MULTIPOINT(", Coordinates({near(), near(), near()}),
                          ")");
    case 2:
      return absl::StrCat("POLYGON(", ring(middle, size), ",",
                          ring(middle, size / 3), ")");
    default:
      return absl::StrCat("MULTIPOLYGON((", ring(middle, size / 3), "),(",
                          ring({middle.x + size, middle.y}, size / 3), "))");
  }
}

TEST(CellsTest, FewCellsHoldAShapeOnOneFace) {
  Random random{17};
  double own_area = 0;
  double area_of_s2 = 0;
  size_t compared = 0;
  for (int round = 0; round != 400; ++round) {
    const auto size = std::pow(10, Uniform(random, -3, 1.3));
    const Point middle{Uniform(random, -180, 180), Uniform(random, -80, 80)};
    const Shapes shapes{{RandomLargeShape(random, middle, size)}};
    irs::geo::GlobeShape shape;
    shape.Read(shapes.At(0));
    irs::geo::FaceCoverer coverer;
    const auto range = coverer.Read(shape.Points());
    if (!range) {
      continue;
    }
    const auto options = Options(Between(random, 4, 20), Between(random, 1, 3));
    constexpr size_t kMost = 1000;
    std::vector<S2CellId> cells;
    ASSERT_TRUE(coverer.Cover(*range, shape.Runs(), options, kMost, cells));
    const auto region = MakeS2ShapeIndexRegion(&shape.Index());
    for (const auto cell : cells) {
      ASSERT_GE(cell.level(), options.min_level());
      ASSERT_LE(cell.level(), options.true_max_level());
      ASSERT_EQ((cell.level() - options.min_level()) % options.level_mod(), 0);
      ASSERT_TRUE(region.MayIntersect(S2Cell{cell}))
        << cell << " " << shapes.Text(0);
    }
    S2RegionCoverer finer;
    finer.mutable_options()->set_max_cells(30);
    finer.mutable_options()->set_max_level(range->LevelFor(options) + 6);
    const S2CellUnion own{cells};
    for (const auto cell : finer.GetInteriorCovering(region)) {
      ASSERT_TRUE(own.Contains(cell)) << cell << " " << shapes.Text(0);
    }
    for (const auto& point : shape.Points()) {
      ASSERT_TRUE(own.Contains(point)) << shapes.Text(0);
    }
    for (const auto& layer : shape.Layers()) {
      for (int at = 0; at != layer.num_edges(); ++at) {
        const auto edge = layer.edge(at);
        for (const auto part : {0.1, 0.25, 0.5, 0.75, 0.9}) {
          ASSERT_TRUE(own.Contains(S2::Interpolate(edge.v0, edge.v1, part)))
            << shapes.Text(0);
        }
      }
    }
    S2RegionCoverer of_s2{options};
    own_area += own.ExactArea() / own.GetCapBound().GetArea();
    area_of_s2 +=
      of_s2.GetCovering(region).ExactArea() / own.GetCapBound().GetArea();
    ++compared;
  }
  EXPECT_GT(compared, 200);
  EXPECT_LT(own_area, 1.05 * area_of_s2);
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
    EXPECT_FALSE(CellSearch::OnPlane(options, shape, Extent::Shape, 0));
    EXPECT_FALSE(CellSearch::OnPlane(options, shape, Extent::Left, 0));
    EXPECT_FALSE(CellSearch::OnGlobe(options, shape, Extent::Shape, reach));
    EXPECT_FALSE(
      CellSearch::OnMapOfGlobe(options, shape, Extent::Centroid, reach));
  }
  Dictionary stored{options, Space::Plane, shapes, 7};
  EXPECT_EQ(
    stored.Find(*CellSearch::OnPlane(options, shapes.At(4), Extent::Shape, 0)),
    (std::set<size_t>{1, 2, 3, 4, 5}));
}

TEST(CellsTest, CellsAreSplitWhereManyShapesAre) {
  constexpr size_t kStored = 20000;
  Random random{7};
  std::vector<std::string> texts;
  for (size_t at = 0; at != kStored; ++at) {
    const auto spread = at % 2 == 0 ? 0.1 : 50.0;
    texts.push_back(absl::StrCat(
      "POINT(",
      Coordinates({{Uniform(random, 0, spread), Uniform(random, 0, spread)}}),
      ")"));
  }
  const auto wanted = [&](const Box& box) {
    texts.push_back(absl::StrCat("POLYGON((",
                                 Coordinates({box.low,
                                              {box.high.x, box.low.y},
                                              box.high,
                                              {box.low.x, box.high.y},
                                              box.low}),
                                 "))"));
  };
  wanted({{20, 20}, {21, 21}});
  wanted({{0.02, 0.02}, {0.03, 0.03}});
  wanted({{0.01, 0.01}, {0.09, 0.09}});
  wanted({{-90, -90}, {-80, -80}});
  const Shapes shapes{texts};
  const auto options = Options();
  Dictionary stored{options, Space::Plane, shapes, kStored};
  const auto inside = [&](size_t at) {
    const auto box = irs::geo::PlaneShape{shapes.At(at)}.Bounds();
    size_t count = 0;
    for (size_t row = 0; row != kStored; ++row) {
      count += box.Covers(irs::geo::PlaneShape{shapes.At(row)}.Bounds());
    }
    return count;
  };
  for (const auto& [at, most_asked, most_more] :
       {std::tuple{kStored, 60, kMostUnsplit},
        std::tuple{kStored + 1, 200, 2 * kMostUnsplit},
        std::tuple{kStored + 2, 1200, size_t{2000}},
        std::tuple{kStored + 3, 40, size_t{0}}}) {
    const auto search =
      CellSearch::OnPlane(options, shapes.At(at), Extent::Shape, 0);
    const auto found = stored.Find(*search);
    EXPECT_LE(stored.Asked(), most_asked) << at - kStored;
    EXPECT_GE(found.size(), inside(at));
    EXPECT_LE(found.size(), inside(at) + most_more) << at - kStored;
    EXPECT_EQ(stored.Find(*search, /*points_only=*/true), found);
  }
}

TEST(CellsTest, TooManyCellsAreNoHelp) {
  const Shapes shapes{{"POINT(1 2)", "LINESTRING(0 0, 100 100)"}};
  auto options = Options();
  options.set_min_level(12);
  const auto reach = S1ChordAngle::Radians(1);
  for (const size_t row : {0, 1}) {
    const auto shape = shapes.At(row);
    EXPECT_FALSE(CellSearch::OnPlane(options, shape, Extent::Left, 0));
    EXPECT_FALSE(CellSearch::OnGlobe(options, shape, Extent::Shape, reach));
    EXPECT_TRUE(CellSearch::OnPlane(options, shapes.At(0), Extent::Shape, 0));
    EXPECT_TRUE(CellSearch::OnPlane(Options(), shape, Extent::Left, 0));
    EXPECT_TRUE(CellSearch::OnGlobe(Options(), shape, Extent::Shape, reach));
  }
}

TEST(CellsTest, SearchesCompareByWhatTheyAsk) {
  const Shapes shapes{{"POINT(1 2)", "POINT(1 3)"}};
  const auto options = Options();
  const auto search = [&](size_t row, Extent extent, double distance) {
    return CellSearch::OnPlane(options, shapes.At(row), extent, distance);
  };
  const auto one = search(0, Extent::Shape, 5);
  EXPECT_EQ(*one, *search(0, Extent::Shape, 5));
  EXPECT_NE(*one, *search(0, Extent::Shape, 6));
  EXPECT_NE(*one, *search(0, Extent::Box, 5));
  EXPECT_NE(*one, *search(1, Extent::Shape, 5));
  const auto reach = S1ChordAngle::Radians(0.1);
  const auto on_globe =
    CellSearch::OnGlobe(options, shapes.At(0), Extent::Shape, reach);
  const auto on_map =
    CellSearch::OnMapOfGlobe(options, shapes.At(0), Extent::Shape, reach);
  EXPECT_EQ(*on_globe,
            *CellSearch::OnGlobe(options, shapes.At(0), Extent::Shape, reach));
  EXPECT_NE(*on_globe, *on_map);
  EXPECT_NE(*on_globe, *one);
}

TEST(CellsTest, WideShapesOfAMapAreMarked) {
  const Shapes shapes{{"POINT(1 2)", "LINESTRING(0 0, 0.4 0.4)",
                       "LINESTRING(0 0, 1 0)", "POINT(190 0)", "POINT(0 89)",
                       "POLYGON((0 0, 0.1 0, 0.1 0.1, 0 0))",
                       "POLYGON((0 0, 1 0, 1 1, 0 0))",
                       "POLYGON((0 0, 0.1 0.1, 0.1 0, 0 0.11, 0 0))"}};
  StoredCells cells{Options(), Space::Plane};
  const auto has = [&](size_t row, std::string_view term) {
    return StoredTerms(cells, shapes.At(row)).contains(std::string{term});
  };
  for (const auto& [row, wide, area] :
       {std::tuple{0, false, false}, std::tuple{1, false, false},
        std::tuple{2, true, false}, std::tuple{3, true, false},
        std::tuple{4, true, false}, std::tuple{5, false, false},
        std::tuple{6, true, false}, std::tuple{7, false, true}}) {
    EXPECT_EQ(has(row, StoredCells::kWideTerm), wide) << row;
    EXPECT_EQ(has(row, StoredCells::kAreaTerm), area) << row;
  }
}

}  // namespace
