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
#include <s2/s1angle.h>
#include <s2/s2cell.h>
#include <s2/s2cell_union.h>
#include <s2/s2closest_edge_query.h>
#include <s2/s2coords.h>
#include <s2/s2edge_distances.h>
#include <s2/s2region_coverer.h>
#include <s2/s2shape_index_region.h>

#include <algorithm>
#include <array>
#include <barrier>
#include <cmath>
#include <functional>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <numbers>
#include <random>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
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
#include "tests/iresearch/utils/geo/shapes.hpp"

namespace {

using irs::geo::Box;
using irs::geo::CellPlace;
using irs::geo::CellSearch;
using irs::geo::Extent;
using irs::geo::FoundCells;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::GeoOptions;
using irs::geo::NumberRange;
using irs::geo::PlaneCells;
using irs::geo::Point;
using irs::geo::SearchReach;
using irs::geo::StoredCells;
using Mark = StoredCells::Mark;
using Space = StoredCells::Space;
using tests::geo::Between;
using tests::geo::Coordinates;
using tests::geo::Random;
using tests::geo::RandomShape;
using tests::geo::Shapes;
using tests::geo::Uniform;

std::set<uint64_t> NumbersOf(StoredCells& cells, const GeometryRow& row) {
  const auto numbers = cells.Read(row);
  return {numbers.begin(), numbers.end()};
}

class Numbers {
 public:
  Numbers(const GeoOptions& options, Space space, const Shapes& shapes,
          size_t count) {
    StoredCells cells{options, space};
    for (size_t row = 0; row != count; ++row) {
      const auto numbers = NumbersOf(cells, shapes.At(row));
      EXPECT_FALSE(numbers.empty()) << row;
      for (const auto number : numbers) {
        _rows.emplace_back(number, row);
      }
    }
    absl::c_sort(_rows);
  }

  uint64_t CountIn(const NumberRange& range) const {
    const auto [first, last] = Places(range);
    return static_cast<uint64_t>(last - first);
  }

  std::set<size_t> Find(const CellSearch& search, bool points_only = false,
                        uint64_t rounded_to = 1, size_t parts = 1,
                        bool roughly = false) {
    std::set<size_t> found;
    _doubtful.clear();
    const auto take = [&](uint64_t row, bool is_inside) {
      found.insert(row);
      if (!is_inside) {
        _doubtful.insert(row);
      }
    };
    for (const auto mark : search.Marks()) {
      const auto [first, last] =
        Places(NumberRange::Of(StoredCells::NumberOf(mark)));
      for (auto at = first; at != last; ++at) {
        take(at->second, /*is_inside=*/false);
      }
    }
    _asked = 0;
    const irs::geo::SearchedRows rows_of{
      .points_only = points_only, .roughly = roughly, .match_inside = true};
    const auto region = search.Open(points_only);
    const auto count_rows = [&](const NumberRange& range) {
      ++_asked;
      const auto rows = CountIn(range);
      return (rows + rounded_to - 1) / rounded_to * rounded_to;
    };
    auto cover = search.Cover(*region, rows_of, count_rows);
    std::vector<irs::geo::CellCover> covers;
    if (parts == 1) {
      covers.push_back(std::move(cover));
    } else {
      cover.Refine(*region, count_rows, parts);
      if (cover.MayImprove()) {
        covers = std::move(cover).Divide(parts);
        EXPECT_LE(covers.size(), 2 * parts);
      } else {
        covers.push_back(std::move(cover));
      }
    }
    std::vector<FoundCells> cells;
    for (auto& part : covers) {
      part.Refine(*region, count_rows);
      EXPECT_FALSE(part.MayImprove());
      cells.append_range(std::move(part).Take(/*by_key=*/points_only));
    }
    for (size_t at = 0; at != cells.size(); ++at) {
      EXPECT_LE(cells[at].numbers.first, cells[at].numbers.last);
      if (at != 0) {
        EXPECT_LT(cells[at - 1].numbers.last, cells[at].numbers.first);
      }
      const auto [first, last] = Places(cells[at].numbers);
      for (auto row = first; row != last; ++row) {
        const auto place = cells[at].are_inside
                             ? CellPlace::Inside
                             : region->Locate(S2CellId{row->first});
        if (place != CellPlace::Outside) {
          take(row->second, place == CellPlace::Inside);
        }
      }
    }
    const auto [first, last] =
      Places(NumberRange::Of(StoredCells::NumberOf(Mark::Apart)));
    for (auto at = first; at != last; ++at) {
      if (found.contains(at->second)) {
        _doubtful.insert(at->second);
      }
    }
    return found;
  }

  size_t Asked() const { return _asked; }
  const std::set<size_t>& Doubtful() const { return _doubtful; }

 private:
  using Row = std::pair<uint64_t, size_t>;

  std::pair<std::vector<Row>::const_iterator, std::vector<Row>::const_iterator>
  Places(const NumberRange& range) const {
    return {absl::c_lower_bound(_rows, Row{range.first, 0}),
            absl::c_upper_bound(
              _rows, Row{range.last, std::numeric_limits<size_t>::max()})};
  }

  std::vector<Row> _rows;
  std::set<size_t> _doubtful;
  size_t _asked = 0;
};

const irs::geo::Globe kEarth{irs::geo::Spheroid{6378137, 1 / 298.257223563}};

constexpr size_t kMostUnsplit = 4 * 16;

struct Counts {
  size_t matches = 0;
  size_t candidates = 0;
  size_t missed = 0;
  std::string first_missed;
};

Counts Compare(
  const GeoOptions& options, Space space, const Shapes& shapes,
  size_t stored_count, size_t wanted_count,
  const std::function<CellSearch::ptr(const GeometryRow&)>& wanted,
  const std::function<bool(const GeometryRow&, const GeometryRow&)>& matches) {
  Numbers stored{options, space, shapes, stored_count};
  Counts counts;
  for (size_t at = stored_count; at != stored_count + wanted_count; ++at) {
    const auto search = wanted(shapes.At(at));
    if (!search) {
      ADD_FAILURE() << "no cells for shape " << at;
      continue;
    }
    const auto found = stored.Find(*search);
    const auto by_estimates =
      stored.Find(*search, /*points_only=*/false, /*rounded_to=*/100);
    const auto together =
      stored.Find(*search, /*points_only=*/false, /*rounded_to=*/1,
                  /*parts=*/16);
    counts.candidates += found.size();
    for (size_t row = 0; row != stored_count; ++row) {
      const bool match = matches(shapes.At(row), shapes.At(at));
      counts.matches += match;
      if (match && !(found.contains(row) && by_estimates.contains(row) &&
                     together.contains(row))) {
        if (counts.missed++ == 0) {
          counts.first_missed =
            absl::StrCat(shapes.Text(row), " near ", shapes.Text(at));
        }
      }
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
         {GeoOptions{}, GeoOptions{.max_cells = 1}, GeoOptions{.max_cells = 3},
          GeoOptions{.max_cells = 40}}) {
      for (const double distance : {0.0, size}) {
        const auto close = Compare(
          options, Space::Plane, shapes, kStored, kWanted,
          [&](const GeometryRow& row) {
            return CellSearch::OnPlane(row, Extent::Shape, distance);
          },
          [&](const GeometryRow& left, const GeometryRow& right) {
            return distances.Within(irs::geo::PlaneShape{left},
                                    irs::geo::PlaneShape{right}, distance);
          });
        EXPECT_EQ(close.missed, 0) << middle.x << " " << middle.y;
        EXPECT_GT(close.matches, 0);
        if (spread < 1e12 && options.max_cells != 1) {
          EXPECT_LT(close.candidates,
                    9 * close.matches + kWanted * kMostUnsplit);
        }
      }
      const auto boxes = Compare(
        options, Space::Plane, shapes, kStored, kWanted,
        [&](const GeometryRow& row) {
          return CellSearch::OnPlane(row, Extent::Box, 0);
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
  const GeoOptions options;
  const auto expect = [&](Extent extent, auto&& matches) {
    const auto counts = Compare(
      options, Space::Plane, shapes, kStored, kWanted,
      [&](const GeometryRow& row) {
        return CellSearch::OnPlane(row, extent, 0);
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
        std::tuple{Point{45, 5}, 2.0, 1.0, 1e4},
        std::tuple{Point{10, 44.5}, 2.0, 1.0, 1e4},
        std::tuple{Point{45, 35.26}, 2.0, 1.0, 1e4},
        std::tuple{Point{0, 0}, 80.0, 9.0, 1e6}}) {
    std::vector<std::string> texts;
    for (size_t at = 0; at != kStored + kWanted; ++at) {
      const Point own{
        std::remainder(middle.x + Uniform(random, -spread, spread), 360),
        middle.y + Uniform(random, -spread, spread)};
      texts.push_back(RandomShape(random, own, size));
    }
    const Shapes shapes{texts};
    const GeoOptions options;
    const auto expect = [&](Space space, Extent extent, auto&& wanted,
                            auto&& matches) {
      const auto counts =
        Compare(options, space, shapes, kStored, kWanted, wanted, matches);
      EXPECT_EQ(counts.missed, 0)
        << middle.x << " " << middle.y << " " << static_cast<int>(extent) << " "
        << static_cast<int>(space) << " " << counts.first_missed;
      EXPECT_GT(counts.matches, 0);
      if (space == Space::Globe) {
        EXPECT_LT(counts.candidates,
                  9 * counts.matches + kWanted * kMostUnsplit);
      }
    };
    const auto is_on_map = [](const GeometryRow& row) {
      return Box{{-180, -90}, {180, 90}}.Covers(
        irs::geo::PlaneShape{row}.Bounds());
    };
    irs::geo::GlobeShape left;
    irs::geo::GlobeShape right;
    for (const auto within : {irs::geo::Globe::kTouching, distance}) {
      for (const bool use_spheroid : {false, true}) {
        const SearchReach reach{globe, within, use_spheroid};
        const auto is_near = [&](const GeometryRow& left_row,
                                 const GeometryRow& right_row) {
          left.Read(left_row);
          right.Read(right_row);
          return distances.Within(globe, left, right,
                                  {globe, within, use_spheroid});
        };
        expect(
          Space::Globe, Extent::Shape,
          [&](const GeometryRow& row) {
            return CellSearch::OnGlobe(row, Extent::Shape, reach);
          },
          is_near);
        expect(
          Space::Plane, Extent::Shape,
          [&](const GeometryRow& row) {
            return CellSearch::OnMapOfGlobe(row, Extent::Shape, reach);
          },
          [&](const GeometryRow& left_row, const GeometryRow& right_row) {
            return is_on_map(left_row) && is_near(left_row, right_row);
          });
      }
    }
    const SearchReach reach{globe, distance, /*use_spheroid=*/false};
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
        return CellSearch::OnGlobe(row, Extent::Centroid, reach);
      },
      centroids_are_near);
    expect(
      Space::Plane, Extent::Centroid,
      [&](const GeometryRow& row) {
        return CellSearch::OnMapOfGlobe(row, Extent::Centroid, reach);
      },
      [&](const GeometryRow& left_row, const GeometryRow& right_row) {
        return is_on_map(left_row) && centroids_are_near(left_row, right_row);
      });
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

TEST(CellsTest, FewCellsHoldAShape) {
  Random random{17};
  double own_area = 0;
  double area_of_s2 = 0;
  size_t on_many_faces = 0;
  for (int round = 0; round != 400; ++round) {
    const auto size = std::pow(10, Uniform(random, 0, 1.3));
    const Point middle{Uniform(random, -180, 180), Uniform(random, -80, 80)};
    const Shapes shapes{{RandomLargeShape(random, middle, size)}};
    irs::geo::GlobeShape shape;
    shape.Read(shapes.At(0));
    const auto most = static_cast<uint32_t>(Between(random, 1, 20));
    std::vector<S2CellId> cells;
    irs::geo::ShapeCoverer coverer;
    const bool are_connected = coverer.Cover(shape, most, cells);
    EXPECT_TRUE(are_connected || shape.Runs().size() != 1 ||
                shape.Runs().front().role == irs::geo::Role::Point)
      << shapes.Text(0);
    const auto region = MakeS2ShapeIndexRegion(&shape.Index());
    ASSERT_FALSE(cells.empty());
    ASSERT_LE(cells.size(), std::max<size_t>(most, S2CellId::kNumFaces));
    for (const auto cell : cells) {
      ASSERT_TRUE(region.MayIntersect(S2Cell{cell}))
        << cell << " " << shapes.Text(0);
    }
    S2RegionCoverer finer;
    finer.mutable_options()->set_max_cells(30);
    finer.mutable_options()->set_max_level(
      std::min(cells.front().level() + 6, S2CellId::kMaxLevel));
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
    S2RegionCoverer of_s2;
    of_s2.mutable_options()->set_max_cells(static_cast<int>(most));
    own_area += own.ExactArea() / own.GetCapBound().GetArea();
    area_of_s2 +=
      of_s2.GetCovering(region).ExactArea() / own.GetCapBound().GetArea();
    on_many_faces += absl::c_any_of(shape.Points(), [&](const S2Point& point) {
      return S2::GetFace(point) != S2::GetFace(shape.At(0));
    });
  }
  EXPECT_GT(on_many_faces, 40);
  EXPECT_LT(own_area, 1.05 * area_of_s2);
}

TEST(CellsTest, WhatLiesAwayFromTheEdgesIsCovered) {
  Random random{29};
  const auto aside = [&](const S2Point& center, double angle, double degrees) {
    const auto reach = S1Angle::Degrees(degrees).radians();
    return S2::FromFrame(
      S2::GetFrame(center),
      S2Point{std::sin(reach) * std::cos(angle),
              std::sin(reach) * std::sin(angle), std::cos(reach)});
  };
  const auto any_angle = [&] {
    return Uniform(random, 0, 2 * std::numbers::pi);
  };
  const auto ring = [&](const S2Point& center, double reach) {
    std::vector<Point> points;
    const auto corners = Between(random, 4, 12);
    for (int at = 0; at != corners; ++at) {
      const S2LatLng place{aside(center, 2 * std::numbers::pi * at / corners,
                                 Uniform(random, 0.9 * reach, reach))};
      points.push_back({place.lng().degrees(), place.lat().degrees()});
    }
    points.push_back(points.front());
    return absl::StrCat("(", Coordinates(points), ")");
  };
  const auto anywhere = [&] {
    return S2LatLng::FromDegrees(
             S1Angle::Radians(std::asin(Uniform(random, -1, 1))).degrees(),
             Uniform(random, -180, 180))
      .ToPoint();
  };
  for (int round = 0; round != 300; ++round) {
    const auto center = anywhere();
    const auto reach = Uniform(random, 30, 88);
    const auto hole = aside(center, any_angle(), Uniform(random, 0, reach / 2));
    const Shapes shapes{{absl::StrCat("POLYGON(", ring(center, reach), ",",
                                      ring(hole, Uniform(random, 1, 5)), ")")}};
    irs::geo::GlobeShape shape;
    shape.Read(shapes.At(0));
    for (const uint32_t most : {1, 4, 8, 20, 200}) {
      std::vector<S2CellId> cells;
      irs::geo::ShapeCoverer coverer;
      std::ignore = coverer.Cover(shape, most, cells);
      const S2CellUnion own{cells};
      for (int at = 0; at != 100; ++at) {
        const auto point = anywhere();
        ASSERT_TRUE(!shape.Contains(point) || own.Contains(point))
          << most << " " << S2LatLng{point} << " " << shapes.Text(0);
      }
    }
  }
}

TEST(CellsTest, ShapesWithoutCells) {
  const Shapes shapes{{"POINT EMPTY", "POINT(NaN 1)",
                       "LINESTRING(0 0, NaN NaN)", "LINESTRING(0 0, inf 1)",
                       "POINT(1 2)", "MULTIPOINT(1 2)",
                       "GEOMETRYCOLLECTION EMPTY", "POINT(1e200 0)",
                       "LINESTRING(0 0, 0 -1e151)"}};
  const auto marked = [](Mark mark) {
    return std::set{StoredCells::NumberOf(mark)};
  };
  for (const auto space : {Space::Plane, Space::Globe}) {
    StoredCells cells{{}, space};
    EXPECT_EQ(NumbersOf(cells, shapes.At(0)), marked(Mark::Empty));
    EXPECT_EQ(NumbersOf(cells, shapes.At(1)), marked(Mark::Anywhere));
    EXPECT_EQ(NumbersOf(cells, shapes.At(2)), marked(Mark::Anywhere));
    EXPECT_EQ(NumbersOf(cells, shapes.At(3)), marked(Mark::Anywhere));
    const auto point = NumbersOf(cells, shapes.At(4));
    ASSERT_EQ(point.size(), 1);
    EXPECT_TRUE(S2CellId{*point.begin()}.is_leaf());
    EXPECT_EQ(NumbersOf(cells, shapes.At(5)), point);
    EXPECT_EQ(NumbersOf(cells, shapes.At(6)), marked(Mark::Empty));
    EXPECT_EQ(NumbersOf(cells, shapes.At(7)), marked(Mark::Anywhere));
    EXPECT_EQ(NumbersOf(cells, shapes.At(8)), marked(Mark::Anywhere));
  }
  const SearchReach reach{kEarth, 600'000};
  for (const size_t row : {0, 1, 2, 3, 6, 7, 8}) {
    const auto shape = shapes.At(row);
    EXPECT_FALSE(CellSearch::OnPlane(shape, Extent::Shape, 0));
    EXPECT_FALSE(CellSearch::OnPlane(shape, Extent::Left, 0));
    EXPECT_FALSE(CellSearch::OnGlobe(shape, Extent::Shape, reach));
    EXPECT_FALSE(CellSearch::OnMapOfGlobe(shape, Extent::Centroid, reach));
  }
  Numbers stored{{}, Space::Plane, shapes, 9};
  EXPECT_EQ(stored.Find(*CellSearch::OnPlane(shapes.At(4), Extent::Shape, 0)),
            (std::set<size_t>{1, 2, 3, 4, 5, 7, 8}));

  const Shapes half_around{{"LINESTRING(10 20, -170 -20)"}};
  StoredCells on_globe{{}, Space::Globe};
  EXPECT_EQ(NumbersOf(on_globe, half_around.At(0)), marked(Mark::Anywhere));
  for (const auto search : {CellSearch::OnGlobe, CellSearch::OnMapOfGlobe}) {
    EXPECT_FALSE(search(half_around.At(0), Extent::Shape, reach, nullptr));
    EXPECT_TRUE(search(half_around.At(0), Extent::Centroid, reach, nullptr));
  }
}

TEST(CellsTest, MarksAreNoCells) {
  const auto last_cell = S2CellId::End(S2CellId::kMaxLevel).id();
  for (const auto mark : magic_enum::enum_values<Mark>()) {
    EXPECT_GT(StoredCells::NumberOf(mark), last_cell);
  }
}

TEST(CellsTest, PointsOfTheGlobeHaveTheNumbersOfS2) {
  Random random{23};
  std::vector<std::string> texts;
  for (int at = 0; at != 3000; ++at) {
    texts.push_back(absl::StrCat(
      "POINT(",
      Coordinates({{Uniform(random, -180, 180), Uniform(random, -90, 90)}}),
      ")"));
  }
  for (const auto* text : {"POINT(180 0)", "POINT(-180 0)", "POINT(45 0)",
                           "POINT(0 90)", "POINT(120 -90)", "POINT(0 0)"}) {
    texts.push_back(text);
  }
  const Shapes shapes{texts};
  StoredCells cells{{}, Space::Globe};
  for (size_t row = 0; row != texts.size(); ++row) {
    const auto point = irs::geo::PointOf(shapes.At(row));
    const S2CellId own{irs::geo::PointAt(Point{point.at[0], point.at[1]})};
    ASSERT_EQ(NumbersOf(cells, shapes.At(row)), std::set{own.id()})
      << shapes.Text(row);
  }
}

TEST(CellsTest, PointsOfThePlaneHaveTheNumbersOfItsCells) {
  for (const Point& point :
       {Point{1, 2}, Point{391390, 5817855}, Point{-1e150, 1e9}}) {
    const Shapes shapes{{absl::StrCat("POINT(", Coordinates({point}), ")")}};
    StoredCells cells{{}, Space::Plane};
    const auto cell =
      PlaneCells::At(PlaneCells::ScaleOf(Box::Of(point, point)), point);
    EXPECT_EQ(NumbersOf(cells, shapes.At(0)), std::set{cell.id()});
  }
}

TEST(CellsTest, TheAntimeridianIsOnePlace) {
  const auto numbers = [](std::string_view wkt) {
    const Shapes shapes{{std::string{wkt}}};
    StoredCells cells{{}, Space::Globe};
    return NumbersOf(cells, shapes.At(0));
  };
  EXPECT_EQ(numbers("POINT(180 7)"), numbers("POINT(-180 7)"));
  EXPECT_EQ(numbers("LINESTRING(180 7, 180 9)"),
            numbers("LINESTRING(-180 7, 180 9)"));
  EXPECT_EQ(numbers("POINT(5 90)"), numbers("POINT(-70 90)"));
}

TEST(CellsTest, PointsAreReadTogetherAsOneByOne) {
  Random random{37};
  std::vector<std::string> texts{
    "POINT EMPTY",    "POINT(NaN 1)",       "POINT(1 inf)",      "POINT(0 0)",
    "POINT(-180 90)", "POINT(1e149 -4e18)", "POINT(1e300 -4e18)"};
  for (int at = 0; at != 300; ++at) {
    texts.push_back(absl::StrCat(
      "POINT(",
      Coordinates({{Uniform(random, -200, 200), Uniform(random, -95, 95)}}),
      ")"));
  }
  const Shapes shapes{texts};
  for (const auto space : {Space::Plane, Space::Globe}) {
    StoredCells cells{{}, space};
    for (const size_t count : {texts.size(), size_t{65}, size_t{1}}) {
      std::vector<uint64_t> together;
      ASSERT_TRUE(cells.ReadPoints(irs::geo::GeometryRows{shapes.All()}, count,
                                   together));
      ASSERT_GE(together.size(), count);
      for (size_t row = 0; row != count; ++row) {
        ASSERT_EQ(NumbersOf(cells, shapes.At(row)), std::set{together[row]})
          << texts[row];
      }
    }
  }
  std::vector<uint64_t> none;
  const Shapes mixed{{"POINT(1 2)", "LINESTRING(0 0, 1 1)"}};
  EXPECT_FALSE((StoredCells{{}, Space::Plane}.ReadPoints(
    irs::geo::GeometryRows{mixed.All()}, 2, none)));
}

TEST(CellsTest, TheCentroidOfAnAreaIsRuledInCheaply) {
  Random random{41};
  size_t ruled_in = 0;
  size_t valid = 0;
  constexpr double kSlack = 2e-4;
  for (int round = 0; round != 4000; ++round) {
    const auto size = std::pow(10, Uniform(random, -6, -0.5));
    const Point middle{Uniform(random, -179, 179), Uniform(random, -84, 84)};
    const bool crosses_itself = round % 4 == 0;
    std::vector<Point> ring;
    const auto corners = Between(random, 3, 20);
    for (int at = 0; at != corners; ++at) {
      const auto angle = 2 * std::numbers::pi *
                         (crosses_itself ? Uniform(random, 0, 1)
                                         : static_cast<double>(at) / corners);
      const auto reach = Uniform(random, size / 5, size);
      ring.push_back({middle.x + reach * std::cos(angle),
                      middle.y + reach * std::sin(angle)});
    }
    ring.push_back(ring.front());
    const Shapes shapes{{absl::StrCat("POLYGON((", Coordinates(ring), "))")}};
    const auto box = irs::geo::PlaneShape{shapes.At(0)}.Bounds();
    const bool holds =
      irs::geo::HoldsCentroidOnGlobe(box, shapes.At(0), kSlack);
    ruled_in += holds && !crosses_itself;
    valid += !crosses_itself && size < 1e-3;
    if (holds) {
      irs::geo::GlobeShape shape;
      shape.Read(shapes.At(0));
      const auto centroid = irs::geo::CentroidOnGlobe(shape);
      ASSERT_TRUE(centroid);
      ASSERT_TRUE(box.Grown(kSlack).Covers(*centroid)) << shapes.Text(0);
    }
  }
  EXPECT_GE(ruled_in, valid);
}

TEST(CellsTest, AShapeHasNoMoreCellsThanAsked) {
  Random random{29};
  for (int round = 0; round != 300; ++round) {
    const auto size = std::pow(10, Uniform(random, -4, 1));
    const Shapes shapes{{RandomShape(
      random, {Uniform(random, -170, 170), Uniform(random, -80, 80)}, size)}};
    for (const auto space : {Space::Plane, Space::Globe}) {
      for (const int most : {1, 2, 4, 16, 200}) {
        StoredCells cells{{.max_cells = most}, space};
        const auto numbers = NumbersOf(cells, shapes.At(0));
        const auto own = absl::c_count_if(
          numbers, [](uint64_t number) { return S2CellId{number}.is_valid(); });
        ASSERT_GT(own, 0) << shapes.Text(0);
        if (most >= S2CellId::kNumFaces || space == Space::Plane) {
          const int aside = space == Space::Globe;
          ASSERT_LE(own, std::max(most, 4) + aside) << shapes.Text(0);
        }
      }
      StoredCells chosen{{}, space};
      const auto by_shape = NumbersOf(chosen, shapes.At(0));
      EXPECT_TRUE(
        absl::c_any_of(std::array{4, 8},
                       [&](int most) {
                         StoredCells cells{{.max_cells = most}, space};
                         return NumbersOf(cells, shapes.At(0)) == by_shape;
                       }))
        << shapes.Text(0);
    }
  }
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
  const GeoOptions options;
  Numbers stored{options, Space::Plane, shapes, kStored};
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
    const auto search = CellSearch::OnPlane(shapes.At(at), Extent::Shape, 0);
    const auto found = stored.Find(*search);
    EXPECT_LE(stored.Asked(), most_asked) << at - kStored;
    EXPECT_GE(found.size(), inside(at));
    EXPECT_LE(found.size(), inside(at) + most_more) << at - kStored;
    const auto by_points = stored.Find(*search, /*points_only=*/true);
    EXPECT_LE(stored.Asked(), most_asked) << at - kStored;
    EXPECT_GE(by_points.size(), inside(at));
    EXPECT_LE(by_points.size(), inside(at) + 4 * most_more) << at - kStored;
  }
}

TEST(CellsTest, PartsFindAsMuchAsTheWholeSearch) {
  constexpr size_t kStored = 20000;
  Random random{53};
  std::vector<std::string> texts;
  for (size_t at = 0; at != kStored; ++at) {
    texts.push_back(absl::StrCat(
      "POINT(", Coordinates({{Uniform(random, 0, 5), Uniform(random, 50, 55)}}),
      ")"));
  }
  texts.emplace_back("LINESTRING(0.5 50.5, 4.5 54.5)");
  const Shapes shapes{texts};
  Numbers on_plane{{}, Space::Plane, shapes, kStored};
  Numbers on_globe{{}, Space::Globe, shapes, kStored};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  const auto line = shapes.At(kStored);
  size_t asked = 0;
  size_t asked_roughly = 0;
  size_t asked_in_parts = 0;
  size_t doubtful = 0;
  size_t doubtful_in_parts = 0;
  const auto compare = [&](Numbers& stored, const CellSearch& search,
                           bool points_only) {
    const auto alone = stored.Find(search, points_only);
    const auto alone_asked = stored.Asked();
    const auto alone_doubtful = stored.Doubtful().size();
    const auto roughly =
      stored.Find(search, points_only, /*rounded_to=*/1, /*parts=*/1,
                  /*roughly=*/true);
    EXPECT_LE(stored.Asked(), alone_asked);
    EXPECT_TRUE(absl::c_includes(roughly, alone));
    asked_roughly += stored.Asked();
    for (const size_t parts : {2, 16, 64}) {
      const auto together =
        stored.Find(search, points_only, /*rounded_to=*/1, parts);
      EXPECT_LE(std::max(alone.size(), together.size()),
                2 * std::min(alone.size(), together.size()));
      asked += alone_asked;
      asked_in_parts += stored.Asked();
      doubtful += alone_doubtful;
      doubtful_in_parts += stored.Doubtful().size();
    }
  };
  const SearchReach near_line{globe, 30000};
  for (const bool points_only : {false, true}) {
    compare(on_globe, *CellSearch::OnGlobe(line, Extent::Shape, near_line),
            points_only);
    compare(on_plane, *CellSearch::OnMapOfGlobe(line, Extent::Shape, near_line),
            points_only);
    compare(on_plane, *CellSearch::OnPlane(line, Extent::Shape, 0.3),
            points_only);
    compare(on_plane, *CellSearch::OnPlane(line, Extent::Shape, 0),
            points_only);
  }
  EXPECT_LT(5 * asked_roughly, asked);
  EXPECT_LT(asked_in_parts, 2 * asked);
  EXPECT_LT(doubtful_in_parts, 2 * doubtful);
}

TEST(CellsTest, PartsGoAsFarAsTheWholeSearch) {
  const Shapes shapes{
    std::vector<std::string>{"LINESTRING(0.5 50.5, 4.5 54.5)"}};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  const auto search =
    CellSearch::OnGlobe(shapes.At(0), Extent::Shape, {globe, 0});
  const auto region = search->Open(/*points_only=*/true);
  size_t asked = 0;
  const auto rows_found = [&](auto&& count_rows, size_t parts) {
    asked = 0;
    auto cover = search->Cover(*region, {.points_only = true}, count_rows);
    cover.Refine(*region, count_rows, parts);
    uint64_t rows = 0;
    for (auto& part : std::move(cover).Divide(parts)) {
      part.Refine(*region, count_rows);
      for (const auto& found : std::move(part).Take(/*by_key=*/false)) {
        rows += found.rows;
      }
    }
    return rows;
  };
  for (const auto& shares :
       {std::array{0.25, 0.25, 0.25, 0.25}, std::array{0.3, 0.05, 0.25, 0.4},
        std::array{0.05, 0.45, 0.45, 0.05}}) {
    for (const double stored : {1e8, 1e10}) {
      const auto rows_before = [&](uint64_t number) {
        double before = 0;
        double rows = stored;
        for (int shift = 2 * S2CellId::kMaxLevel - 1; shift > 0; shift -= 2) {
          const auto quarter = (number >> shift) & 3;
          before +=
            rows * absl::c_accumulate(std::span{shares}.first(quarter), 0.0);
          rows *= shares[quarter];
        }
        return before;
      };
      const auto count_rows = [&](const NumberRange& range) {
        ++asked;
        return static_cast<uint64_t>(rows_before(range.last) -
                                     rows_before(range.first));
      };
      const auto alone = rows_found(count_rows, 1);
      const auto asked_alone = asked;
      for (const size_t parts : {2, 4, 8, 16, 64}) {
        EXPECT_LE(rows_found(count_rows, parts), 2 * alone)
          << parts << " parts, " << stored << " rows, " << shares[0];
        EXPECT_LE(asked, asked_alone + asked_alone / 2)
          << parts << " parts, " << stored << " rows, " << shares[0];
      }
    }
  }
}

TEST(CellsTest, WhatLiesInsideMatches) {
  constexpr size_t kStored = 6000;
  Random random{41};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  std::vector<std::string> texts;
  for (size_t at = 0; at != kStored; ++at) {
    const Point own{13 + std::normal_distribution<double>{0, 1}(random),
                    52 + std::normal_distribution<double>{0, 1}(random)};
    texts.push_back(at % 60 == 0 ? RandomLargeShape(random, own, 1)
                    : at % 4 == 0
                      ? RandomShape(random, own, 0.02)
                      : absl::StrCat("POINT(", Coordinates({own}), ")"));
  }
  for (const std::string_view wanted :
       {"POINT(13.1 52.2)", "LINESTRING(11 51, 13 52.4, 15 51.5)",
        "MULTIPOINT(12 52, 14 52)",
        "POLYGON((11.5 51, 14.5 51.2, 14 53, 13 52, 12 53.5, 11.5 51))",
        "POLYGON((11 50, 15 50, 15 54, 11 54, 11 50),"
        "(12.5 51.5, 13.5 51.5, 13.5 52.5, 12.5 52.5, 12.5 51.5))",
        "GEOMETRYCOLLECTION(POLYGON((12 51, 14 51, 14 53, 12 53, 12 51)),"
        "LINESTRING(11 52, 15 52), POINT(13.5 51.5))"}) {
    texts.emplace_back(wanted);
  }
  const Shapes shapes{texts};
  Numbers on_plane{{}, Space::Plane, shapes, kStored};
  Numbers on_globe{{}, Space::Globe, shapes, kStored};
  const auto check = [&](Numbers& stored, const CellSearch& search,
                         double least_part, auto&& matches) {
    for (const uint64_t rounded_to : {1, 40}) {
      const auto found = stored.Find(search, /*points_only=*/false, rounded_to);
      size_t certain = 0;
      size_t wrong = 0;
      size_t matching = 0;
      for (const auto row : found) {
        const bool match = matches(shapes.At(row));
        const bool is_certain = !stored.Doubtful().contains(row);
        matching += match;
        certain += is_certain;
        wrong += is_certain && !match;
      }
      EXPECT_EQ(0, wrong);
      EXPECT_GE(static_cast<double>(certain),
                least_part * static_cast<double>(matching));
    }
  };
  irs::geo::PlaneDistance distances;
  irs::geo::GlobeDistance globe_distances;
  irs::geo::GlobeShape left;
  irs::geo::GlobeShape right;
  irs::geo::Relate relate;
  irs::geo::RelateShape stored_shape;
  irs::geo::RelateShape area;
  for (size_t at = kStored; at != texts.size(); ++at) {
    SCOPED_TRACE(texts[at]);
    const auto wanted = shapes.At(at);
    const irs::geo::PlaneShape own{wanted};
    right.Read(wanted);
    area.Read(wanted);
    const auto is_within = [&](const GeometryRow& row) {
      stored_shape.Read(row);
      return relate.Holds(irs::geo::Relation::Within, stored_shape, area) &&
             relate.Holds(irs::geo::Relation::CoveredBy, stored_shape, area);
    };
    const bool has_area = own.HasAreas();
    const bool is_mixed =
      wanted.Shape().type == duckdb::GeometryType::GEOMETRYCOLLECTION;
    for (const double distance : {0.0, 0.3, 1.2}) {
      SCOPED_TRACE(distance);
      const double least_part = distance > 1            ? 0.6
                                : has_area && !is_mixed ? 0.4
                                                        : 0;
      check(on_plane, *CellSearch::OnPlane(wanted, Extent::Shape, distance),
            least_part, [&](const GeometryRow& row) {
              const irs::geo::PlaneShape shape{row};
              return distances.Within(shape, own, distance) &&
                     (!has_area || distance != 0 || is_within(row));
            });
      check(on_plane,
            *CellSearch::OnPlane(wanted, Extent::Farthest, distance + 2), 0,
            [&](const GeometryRow& row) {
              return irs::geo::PlaneDistance{}
                       .Farthest(irs::geo::PlaneShape{row}, own)
                       .distance <= distance + 2;
            });
      const double metres = std::max(distance * 1.1e5, 1e-5);
      const SearchReach reach{globe, metres};
      for (const bool use_spheroid : {false, true}) {
        const SearchReach on_surface{globe, metres, use_spheroid};
        const auto is_near = [&](const GeometryRow& row) {
          left.Read(row);
          return globe_distances.Within(globe, left, right,
                                        {globe, metres, use_spheroid});
        };
        check(on_globe, *CellSearch::OnGlobe(wanted, Extent::Shape, on_surface),
              least_part, is_near);
        check(on_plane,
              *CellSearch::OnMapOfGlobe(wanted, Extent::Shape, on_surface),
              distance > 1 ? 0.6 : 0, is_near);
        if (has_area && !is_mixed && metres < 1) {
          check(on_globe,
                *CellSearch::OnGlobe(wanted, Extent::Shape, on_surface),
                least_part, [&](const GeometryRow& row) {
                  left.Read(row);
                  return globe_distances.Covers(globe, right, left);
                });
        }
      }
      check(on_plane,
            *CellSearch::OnMapOfGlobe(wanted, Extent::Centroid, reach),
            distance > 1 ? 0.6 : 0, [&](const GeometryRow& row) {
              left.Read(row);
              return globe.Distance(*irs::geo::CentroidOnGlobe(left),
                                    *irs::geo::CentroidOnGlobe(right),
                                    /*use_spheroid=*/true) <= metres;
            });
      check(on_globe, *CellSearch::OnGlobe(wanted, Extent::Centroid, reach),
            distance > 1 ? 0.6 : 0, [&](const GeometryRow& row) {
              left.Read(row);
              return globe.Distance(*irs::geo::CentroidOnGlobe(left),
                                    *irs::geo::CentroidOnGlobe(right),
                                    /*use_spheroid=*/true) <= metres;
            });
    }
    check(on_plane, *CellSearch::OnPlane(wanted, Extent::Box, 0),
          has_area ? 0.4 : 0, [&](const GeometryRow& row) {
            return own.Bounds().Covers(irs::geo::PlaneShape{row}.Bounds());
          });
  }
}

TEST(CellsTest, PointsAreDecidedByTheirKeys) {
  Random random{67};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  irs::geo::GlobeDistance distances;
  irs::geo::GlobeShape searched;
  irs::geo::GlobeShape other;
  for (const std::string_view text :
       {"LINESTRING(11 51, 13 52.4, 15 51.5)",
        "MULTIPOINT(12 52, 14 52, 14.5 53)",
        "POLYGON((11 50, 15 50, 15 54, 11 54, 11 50),"
        "(12.5 51.5, 12.5 52.5, 13.5 52.5, 13.5 51.5, 12.5 51.5))",
        "POLYGON((13 52, 13.000000002 52, 13 52.000000002, 13 52))",
        "LINESTRING(-170 -60, -60 10, 60 20, 170 -60)",
        "POLYGON((-100 -50, 0 -60, 100 -50, 90 60, 0 70, -90 60, -100 -50))"}) {
    SCOPED_TRACE(text);
    const Shapes wanted{{std::string{text}}};
    searched.Read(wanted.At(0));
    for (const double metres : {1e-5, 0.02, 30.0, 20000.0, 2e6, 1.1e7}) {
      SCOPED_TRACE(metres);
      for (const bool use_spheroid : {false, true}) {
        const auto is_near = [&](const Point& place) {
          const Shapes shape{
            {absl::StrCat("POINT(", Coordinates({place}), ")")}};
          other.Read(shape.At(0));
          return distances.Within(globe, other, searched,
                                  {globe, metres, use_spheroid});
        };
        const auto around = 2 * metres / 1e5;
        const auto anywhere = [&] {
          const auto& corner =
            searched.DegreesAt(random() % searched.VertexCount());
          return Point{
            std::clamp(corner.x + Uniform(random, -around, around), -180.,
                       180.),
            std::clamp(corner.y + Uniform(random, -around, around), -90., 90.)};
        };
        std::vector<Point> places;
        for (size_t at = 0; at != 60; ++at) {
          places.push_back(anywhere());
          auto from = anywhere();
          auto to = anywhere();
          const bool starts_near = is_near(from);
          for (int step = 0; step != 45 && is_near(to) != starts_near; ++step) {
            const Point middle{(from.x + to.x) / 2, (from.y + to.y) / 2};
            (is_near(middle) == starts_near ? from : to) = middle;
          }
          places.push_back(from);
          places.push_back(to);
        }
        std::vector<std::string> texts;
        for (const auto& place : places) {
          texts.push_back(absl::StrCat("POINT(", Coordinates({place}), ")"));
        }
        const Shapes shapes{texts};
        for (const auto space : {Space::Plane, Space::Globe}) {
          const SearchReach reach{globe, metres, use_spheroid};
          const auto search =
            space == Space::Plane
              ? CellSearch::OnMapOfGlobe(wanted.At(0), Extent::Shape, reach)
              : CellSearch::OnGlobe(wanted.At(0), Extent::Shape, reach);
          if (!search) {
            continue;
          }
          StoredCells cells{GeoOptions{}, space};
          std::vector<S2CellId> keys;
          for (size_t at = 0; at != places.size(); ++at) {
            const auto numbers = cells.Read(shapes.At(at));
            ASSERT_EQ(1, numbers.size());
            keys.emplace_back(numbers.front());
            ASSERT_TRUE(keys.back().is_leaf());
          }
          const auto region = search->Open(/*points_only=*/true);
          std::vector<CellPlace> found(keys.size());
          region->LocateKeys(keys, found.data());
          size_t unsure = 0;
          for (size_t at = 0; at != places.size(); ++at) {
            unsure += found[at] == CellPlace::Unsure;
            if (found[at] != CellPlace::Unsure) {
              EXPECT_EQ(found[at] == CellPlace::Inside, is_near(places[at]))
                << texts[at];
            }
          }
          if (metres >= 30 && metres < 1e7) {
            EXPECT_LT(unsure, 0.75 * static_cast<double>(places.size()));
          }
        }
      }
    }
  }
}

TEST(CellsTest, CirclesOnTheGlobeHoldTheirCells) {
  constexpr size_t kRounds = 4000;
  Random random{61};
  size_t covered = 0;
  size_t beyond = 0;
  for (size_t round = 0; round != kRounds; ++round) {
    const Point middle{
      round % 5 == 0 ? 179.9 : Uniform(random, -180, 180),
      round % 7 == 0
        ? 89.5
        : S1Angle::Radians(std::asin(Uniform(random, -1, 1))).degrees()};
    const auto metres = std::exp(Uniform(random, std::log(1e2), std::log(8e6)));
    const bool use_spheroid = round % 3 != 0;
    const Shapes shapes{{absl::StrCat("POINT(", Coordinates({middle}), ")")}};
    const auto search = CellSearch::OnMapOfGlobe(
      shapes.At(0), Extent::Shape, {kEarth, metres, use_spheroid});
    const auto region = search->Open(/*points_only=*/true);
    const auto with_shapes = search->Open(/*points_only=*/false);
    const auto away = metres / 1.1e5 * Uniform(random, 0.9, 1.1);
    const auto angle = Uniform(random, 0, 2 * std::numbers::pi);
    const auto shrinks =
      std::max(std::cos(S1Angle::Degrees(middle.y).radians()), 0.01);
    auto place = Point{middle.x + away * std::cos(angle) / shrinks,
                       middle.y + away * std::sin(angle)};
    place.x = std::remainder(place.x, 360);
    place.y = std::clamp(place.y, -90.0, 90.0);
    const auto cell =
      PlaneCells::At(PlaneCells::ScaleOf(Box::Of(place, place)), place)
        .parent(Between(random, 4, 20));
    auto box = PlaneCells::BoxOf(cell);
    box = {{std::max(box.low.x, -180.0), std::max(box.low.y, -90.0)},
           {std::min(box.high.x, 180.0), std::min(box.high.y, 90.0)}};
    const auto found = region->Locate(cell);
    const auto found_shapes = with_shapes->Locate(cell);
    const bool covers = found == CellPlace::Inside;
    const bool meets = found != CellPlace::Outside;
    EXPECT_TRUE(found_shapes != CellPlace::Inside || covers);
    EXPECT_TRUE(!meets || found_shapes != CellPlace::Outside);
    covered += covers;
    beyond += !meets;
    const auto at_least = region->DistanceTo(cell);
    for (int at = 0; at != 40; ++at) {
      const Point row{at % 4 == 0   ? box.low.x
                      : at % 4 == 1 ? box.high.x
                                    : Uniform(random, box.low.x, box.high.x),
                      at % 3 == 0   ? box.low.y
                      : at % 3 == 1 ? box.high.y
                                    : Uniform(random, box.low.y, box.high.y)};
      const auto distance = kEarth.Distance(middle, row, use_spheroid);
      if (covers) {
        EXPECT_LE(distance, metres) << round;
      } else if (!meets) {
        EXPECT_GT(distance, metres) << round;
      }
      EXPECT_GE(distance,
                at_least * kEarth.ShortestPerRadian(use_spheroid) - 1e-6);
    }
  }
  EXPECT_GT(covered, kRounds / 10);
  EXPECT_GT(beyond, kRounds / 10);
}

TEST(CellsTest, NoPlaceIsNearerThanItsCell) {
  constexpr double kSlack = 1e-9;
  Random random{45};
  size_t beyond_a_pole = 0;
  for (size_t round = 0; round != 4000; ++round) {
    const Point middle{Uniform(random, -170, 170), Uniform(random, -80, 80)};
    const Shapes shapes{
      {round % 2 == 0
         ? absl::StrCat("POINT(", Coordinates({middle}), ")")
         : RandomShape(random, middle, Uniform(random, 0.001, 9))}};
    irs::geo::GlobeShape shape;
    shape.Read(shapes.At(0));
    S2ClosestEdgeQuery nearest{&shape.Index()};
    const bool on_map = round % 4 < 2;
    const auto search =
      on_map
        ? CellSearch::OnMapOfGlobe(shapes.At(0), Extent::Shape, {kEarth, 0})
        : CellSearch::OnGlobe(shapes.At(0), Extent::Shape, {kEarth, 0});
    const auto region = search->Open(/*points_only=*/true);
    for (size_t at = 0; at != 8; ++at) {
      const Point place{Uniform(random, -180, 180), Uniform(random, -90, 90)};
      const auto level = Between(random, 2, 20);
      const auto cell =
        on_map
          ? PlaneCells::At(PlaneCells::ScaleOf(Box::Of(place, place)), place)
              .parent(level)
          : S2CellId{S2LatLng::FromDegrees(place.y, place.x)}.parent(level);
      const auto at_least = region->DistanceTo(cell);
      for (size_t sample = 0; sample != 8; ++sample) {
        auto inside = cell;
        while (!inside.is_leaf()) {
          inside = inside.child(Between(random, 0, 3));
        }
        const auto box = PlaneCells::BoxOf(inside);
        if (on_map && !Box{{-180, -90}, {180, 90}}.Covers(box)) {
          continue;
        }
        const auto point =
          on_map ? S2LatLng::FromDegrees(box.low.y, box.low.x).ToPoint()
                 : inside.ToPoint();
        S2ClosestEdgeQuery::PointTarget target{point};
        ASSERT_LE(at_least, nearest.GetDistance(&target).radians() + kSlack)
          << round << " " << S2LatLng{point} << " " << shapes.Text(0);
        const auto turn = std::abs(
          std::remainder(S2LatLng{point}.lng().degrees() - middle.x, 360));
        beyond_a_pole += turn > 90;
      }
    }
  }
  EXPECT_GT(beyond_a_pole, 10000);
}

TEST(CellsTest, ThreadsShareOneSearch) {
  constexpr size_t kThreads = 8;
  const auto circle = [](double radius) {
    constexpr int kCorners = 50;
    std::vector<Point> ring;
    for (int at = 0; at <= kCorners; ++at) {
      const auto angle = 2 * std::numbers::pi * (at % kCorners) / kCorners;
      ring.push_back(
        {2.35 + radius * std::cos(angle), 48.86 + radius * std::sin(angle)});
    }
    return absl::StrCat("POLYGON((", Coordinates(ring), "))");
  };
  const Shapes shapes{
    {"POINT(2.35 48.86)", "LINESTRING(0 45, 8 52)", circle(0.05), circle(40)}};
  Random random{44};
  std::vector<S2CellId> on_plane;
  std::vector<S2CellId> on_globe;
  for (size_t at = 0; at != 64; ++at) {
    const Point place{Uniform(random, 2.2, 2.5), Uniform(random, 48.8, 48.9)};
    const auto level = Between(random, 8, S2CellId::kMaxLevel);
    on_plane.push_back(
      PlaneCells::At(PlaneCells::ScaleOf(Box::Of(place, place)), place)
        .parent(level));
    on_globe.push_back(
      S2CellId{S2LatLng::FromDegrees(place.y, place.x)}.parent(level));
  }
  const SearchReach reach{kEarth, 1000};
  for (size_t round = 0; round != 50; ++round) {
    for (size_t row = 0; row != 4; ++row) {
      const auto shape = shapes.At(row);
      const std::array searches{
        CellSearch::OnPlane(shape, Extent::Shape, 0.01),
        CellSearch::OnMapOfGlobe(shape, Extent::Shape, reach),
        CellSearch::OnGlobe(shape, Extent::Shape, reach)};
      for (size_t kind = 0; kind != searches.size(); ++kind) {
        const auto& cells = kind == 2 ? on_globe : on_plane;
        std::array<std::vector<CellPlace>, kThreads> places;
        std::barrier start{kThreads};
        std::vector<std::thread> threads;
        for (auto& own : places) {
          threads.emplace_back([&] {
            const auto region = searches[kind]->Open(/*points_only=*/true);
            start.arrive_and_wait();
            for (const auto cell : cells) {
              own.push_back(region->Locate(cell));
            }
          });
        }
        for (auto& thread : threads) {
          thread.join();
        }
        for (const auto& own : places) {
          ASSERT_EQ(places[0], own) << row << " " << kind;
        }
      }
    }
  }
}

TEST(CellsTest, CellsThatReachTheLimitAreUncertain) {
  Random random{43};
  irs::geo::PlaneDistance distances;
  size_t covered = 0;
  constexpr size_t kRounds = 2000;
  for (size_t round = 0; round != kRounds; ++round) {
    const Point place{Uniform(random, 1e7, 1.5e7), Uniform(random, 1e7, 1.5e7)};
    const auto cell =
      PlaneCells::At(PlaneCells::ScaleOf(Box::Of(place, place)), place)
        .parent(24);
    const auto box = PlaneCells::BoxOf(cell);
    const auto side = box.high.x - box.low.x;
    const auto away = Uniform(random, 0, side);
    const auto before = Uniform(random, 1, 100) * side;
    const auto after = Uniform(random, 1, 100) * side;
    const auto fall = 1 + Uniform(random, -1e-7, 1e-7);
    const Point through{box.low.x - away, box.low.y - away};
    const Shapes shapes{
      {absl::StrCat(
         "LINESTRING(",
         Coordinates({{through.x - before, through.y + before},
                      {through.x + after, through.y - after * fall}}),
         ")"),
       absl::StrCat("POINT(", Coordinates({box.high}), ")")}};
    const auto line = shapes.At(0);
    const auto distance =
      distances
        .Between(irs::geo::PlaneShape{line}, irs::geo::PlaneShape{shapes.At(1)})
        .distance;
    const auto covers = [&](double limit) {
      return CellSearch::OnPlane(line, Extent::Shape, limit)
               ->Open(/*points_only=*/true)
               ->Locate(cell) == CellPlace::Inside;
    };
    EXPECT_FALSE(covers(std::nextafter(distance, 0))) << round;
    covered += covers(distance + 1e-3 * side);
  }
  EXPECT_EQ(kRounds, covered);
}

TEST(CellsTest, WideQuestionsHaveCells) {
  const Shapes shapes{{"POINT(1 2)", "LINESTRING(0 0, 100 100)"}};
  const SearchReach reach{kEarth, 6'000'000};
  for (const size_t row : {0, 1}) {
    const auto shape = shapes.At(row);
    EXPECT_TRUE(CellSearch::OnPlane(shape, Extent::Left, 0));
    EXPECT_TRUE(CellSearch::OnGlobe(shape, Extent::Shape, reach));
  }
}

TEST(CellsTest, TheNearestCellsComeFirst) {
  constexpr size_t kStored = 5000;
  Random random{31};
  const irs::geo::Globe globe{irs::geo::Spheroid{1, 0}};
  irs::geo::PlaneDistance on_plane;
  irs::geo::GlobeDistance on_globe;
  std::vector<std::string> texts;
  for (size_t at = 0; at != kStored; ++at) {
    const Point own{Uniform(random, -20, 20), Uniform(random, 30, 60)};
    texts.push_back(at % 2 == 0
                      ? RandomShape(random, own, 0.3)
                      : absl::StrCat("POINT(", Coordinates({own}), ")"));
  }
  texts.push_back("POINT(3 45)");
  texts.push_back("LINESTRING(-3 40, 4 50, 5 41)");
  texts.push_back("POLYGON((0 40, 9 41, 5 50, 0 40))");
  const Shapes shapes{texts};
  const auto check = [&](Space space, size_t wanted, const CellSearch& search,
                         auto&& distance_to) {
    StoredCells cells{{}, space};
    std::vector<std::pair<uint64_t, size_t>> rows;
    for (size_t row = 0; row != kStored; ++row) {
      for (const auto number : NumbersOf(cells, shapes.At(row))) {
        rows.emplace_back(number, row);
      }
    }
    std::set<size_t> taken;
    std::vector<std::pair<double, size_t>> bounds;
    const auto region = search.Open(/*points_only=*/false);
    search.WalkOutwards(
      *region, /*points_only=*/false,
      [&](const NumberRange& range) {
        return absl::c_count_if(rows, [&](const auto& row) {
          return range.first <= row.first && row.first <= range.last;
        });
      },
      [&](const NumberRange& range) {
        for (const auto& [number, row] : rows) {
          if (range.first <= number && number <= range.last) {
            taken.insert(row);
          }
        }
      },
      [&](double distance) {
        bounds.emplace_back(distance, taken.size());
        for (size_t row = 0; row < kStored; row += 97) {
          if (!taken.contains(row)) {
            EXPECT_GE(distance_to(row), distance * (1 - 1e-9)) << row;
          }
        }
        return taken.size() < 300;
      });
    EXPECT_GE(taken.size(), 300) << wanted;
    EXPECT_LT(taken.size(), kStored / 2) << wanted;
    EXPECT_TRUE(absl::c_is_sorted(bounds)) << wanted;
  };
  for (size_t wanted = kStored; wanted != texts.size(); ++wanted) {
    const auto shape = shapes.At(wanted);
    const irs::geo::PlaneShape own{shape};
    check(Space::Plane, wanted, *CellSearch::OnPlane(shape, Extent::Shape, 0),
          [&](size_t row) {
            return on_plane.Between(irs::geo::PlaneShape{shapes.At(row)}, own)
              .distance;
          });
    irs::geo::GlobeShape left;
    irs::geo::GlobeShape right;
    right.Read(shape);
    check(Space::Globe, wanted,
          *CellSearch::OnGlobe(shape, Extent::Shape, {kEarth, 0}),
          [&](size_t row) {
            left.Read(shapes.At(row));
            return on_globe.Between(globe, left, right, /*use_spheroid=*/false)
              ->meters;
          });
  }
}

TEST(CellsTest, SearchesCompareByWhatTheyAsk) {
  const Shapes shapes{{"POINT(1 2)", "POINT(1 3)"}};
  const auto search = [&](size_t row, Extent extent, double distance) {
    return CellSearch::OnPlane(shapes.At(row), extent, distance);
  };
  const auto one = search(0, Extent::Shape, 5);
  EXPECT_EQ(*one, *search(0, Extent::Shape, 5));
  EXPECT_NE(*one, *search(0, Extent::Shape, 6));
  EXPECT_NE(*one, *search(0, Extent::Box, 5));
  EXPECT_NE(*one, *search(1, Extent::Shape, 5));
  const SearchReach reach{kEarth, 600'000};
  const auto on_globe = CellSearch::OnGlobe(shapes.At(0), Extent::Shape, reach);
  const auto on_map =
    CellSearch::OnMapOfGlobe(shapes.At(0), Extent::Shape, reach);
  EXPECT_EQ(*on_globe,
            *CellSearch::OnGlobe(shapes.At(0), Extent::Shape, reach));
  EXPECT_NE(*on_globe, *on_map);
  EXPECT_NE(*on_globe, *one);
}

TEST(CellsTest, WideShapesWithShortEdgesHaveCells) {
  constexpr size_t kStored = 200;
  constexpr size_t kWanted = 100;
  constexpr double kDistance = 50000;
  Random random{47};
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  std::vector<std::string> texts;
  for (size_t at = 0; at != kStored; ++at) {
    const Point middle{Uniform(random, -150, 150), Uniform(random, -70, 70)};
    const auto width = Uniform(random, 1, 12);
    const auto height = Uniform(random, 1, 12);
    const auto turns = Uniform(random, 0.3, 0.9);
    std::vector<Point> points;
    constexpr int kCorners = 240;
    for (int corner = 0; corner != kCorners; ++corner) {
      const auto angle = 2 * std::numbers::pi * corner / kCorners;
      const auto reach = 1 + 0.2 * std::sin(7 * angle);
      points.push_back({middle.x + width * reach * std::cos(angle),
                        middle.y + height * reach * std::sin(angle)});
    }
    if (at % 3 == 0) {
      points.resize(static_cast<size_t>(kCorners * turns));
      texts.push_back(absl::StrCat("LINESTRING(", Coordinates(points), ")"));
    } else {
      points.push_back(points.front());
      texts.push_back(absl::StrCat("POLYGON((", Coordinates(points), "))"));
    }
  }
  irs::geo::GlobeShape left;
  irs::geo::GlobeShape right;
  const Shapes stored{texts};
  for (size_t at = 0; at != kWanted; ++at) {
    left.Read(stored.At(at));
    const auto own =
      at % 2 == 0 ? Point{Uniform(random, -160, 160), Uniform(random, -80, 80)}
                  : *irs::geo::CentroidOnGlobe(left);
    texts.push_back(absl::StrCat("POINT(", Coordinates({own}), ")"));
  }
  const Shapes shapes{texts};
  StoredCells cells{{}, Space::Plane};
  size_t marked = 0;
  for (size_t row = 0; row != kStored; ++row) {
    marked += NumbersOf(cells, shapes.At(row))
                .contains(StoredCells::NumberOf(Mark::Wide));
  }
  EXPECT_LT(marked, kStored / 4);
  irs::geo::GlobeDistance distances;
  const SearchReach reach{globe, kDistance};
  const auto near = Compare(
    {}, Space::Plane, shapes, kStored, kWanted,
    [&](const GeometryRow& row) {
      return CellSearch::OnMapOfGlobe(row, Extent::Shape, reach);
    },
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      left.Read(left_row);
      right.Read(right_row);
      return distances.Within(globe, left, right,
                              {globe, kDistance, /*use_spheroid=*/true});
    });
  EXPECT_EQ(near.missed, 0) << near.first_missed;
  EXPECT_GT(near.matches, 0);
  const auto centered = Compare(
    {}, Space::Plane, shapes, kStored, kWanted,
    [&](const GeometryRow& row) {
      return CellSearch::OnMapOfGlobe(row, Extent::Centroid, reach);
    },
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      left.Read(left_row);
      right.Read(right_row);
      return globe.Distance(*irs::geo::CentroidOnGlobe(left),
                            *irs::geo::CentroidOnGlobe(right),
                            /*use_spheroid=*/true) <= kDistance;
    });
  EXPECT_EQ(centered.missed, 0) << centered.first_missed;
  EXPECT_GE(centered.matches, kWanted / 2);
}

TEST(CellsTest, WideShapesOfAMapAreMarked) {
  const Shapes shapes{{"POINT(1 2)", "LINESTRING(0 0, 0.4 0.4)",
                       "LINESTRING(0 0, 1 0)", "POINT(190 0)", "POINT(0 89)",
                       "POLYGON((0 0, 0.1 0, 0.1 0.1, 0 0))",
                       "POLYGON((0 0, 1 0, 1 1, 0 0))",
                       "POLYGON((0 0, 0.1 0.1, 0.1 0, 0 0.11, 0 0))",
                       "LINESTRING(0 0, 0.4 0, 0.8 0, 1.2 0)",
                       "LINESTRING(0 60, 0.4 60, 0.8 60, 1.2 60)",
                       "POLYGON((0 0, 0.4 0, 0.8 0, 0.8 0.4, 0.8 0.8, 0.4 0.8,"
                       " 0 0.8, 0 0.4, 0 0))",
                       "MULTIPOINT(0 0, 60 0)", "MULTIPOINT(0 0, 100 0)",
                       "LINESTRING(0 86, 0.1 86)", "LINESTRING(-170 0, 170 0)",
                       "POLYGON((0 80, 120 80, -120 80, 0 80))",
                       "POLYGON((-100 -60, 100 -60, 100 60, -100 60, "
                       "-100 -60))"}};
  StoredCells cells{{}, Space::Plane};
  const auto has = [&](size_t row, Mark mark) {
    return NumbersOf(cells, shapes.At(row))
      .contains(StoredCells::NumberOf(mark));
  };
  for (const auto& [row, wide, aside] :
       {std::tuple{0, false, false}, std::tuple{1, false, false},
        std::tuple{2, false, false}, std::tuple{3, false, false},
        std::tuple{4, false, false}, std::tuple{5, false, false},
        std::tuple{6, false, false}, std::tuple{7, false, true},
        std::tuple{8, false, false}, std::tuple{9, false, true},
        std::tuple{10, false, false}, std::tuple{11, false, false},
        std::tuple{12, false, false}, std::tuple{13, false, false},
        std::tuple{14, true, false}, std::tuple{15, true, false},
        std::tuple{16, true, false}}) {
    EXPECT_EQ(has(row, Mark::Wide), wide) << row;
    EXPECT_EQ(has(row, Mark::CentroidAside), aside) << row;
  }
}

}  // namespace
