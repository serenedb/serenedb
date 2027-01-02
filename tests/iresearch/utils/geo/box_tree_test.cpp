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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <numbers>
#include <random>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/geo/box_order.hpp"
#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/geo/globe_box.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/nearest_walk.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::geo::BoxPlace;
using irs::geo::BoxTree;
using irs::geo::BoxWalk;
using irs::geo::FloatBox;
using irs::geo::NearestAsk;
using irs::geo::NearestWalk;
using irs::geo::Point;
using irs::geo::ShapePair;

constexpr auto kInfinity = std::numeric_limits<float>::infinity();

template<size_t Axes>
std::vector<FloatBox<Axes>> RandomBoxes(std::mt19937_64& random, size_t count,
                                        float spread, float size) {
  std::uniform_real_distribution<float> place{-spread, spread};
  std::uniform_real_distribution<float> width{0, size};
  std::vector<FloatBox<Axes>> boxes(count);
  for (auto& box : boxes) {
    for (size_t axis = 0; axis != Axes; ++axis) {
      box.low[axis] = place(random);
      box.high[axis] = box.low[axis] + width(random);
    }
  }
  return boxes;
}

template<size_t Axes>
bool Meet(const FloatBox<Axes>& left, const FloatBox<Axes>& right) {
  for (size_t axis = 0; axis != Axes; ++axis) {
    if (!(left.low[axis] <= right.high[axis] &&
          left.high[axis] >= right.low[axis])) {
      return false;
    }
  }
  return true;
}

template<size_t Axes>
std::vector<const FloatBox<Axes>*> InOrder(
  const std::vector<FloatBox<Axes>>& boxes,
  irs::Parallel parallel = irs::Serial) {
  const auto in_first = static_cast<uint32_t>(boxes.size() / 3);
  const std::array<const FloatBox<Axes>*, 2> blocks{boxes.data(),
                                                    boxes.data() + in_first};
  std::vector<BoxPlace> places;
  for (uint32_t at = 0; at != boxes.size(); ++at) {
    const bool is_first = at < in_first;
    places.push_back({.code = 0,
                      .block = is_first ? 0U : 1U,
                      .at = is_first ? at : at - in_first});
  }
  OrderByPlace(std::span{places}, irs::geo::BoxBlocks<Axes>{blocks},
               duckdb::Allocator::DefaultAllocator(), parallel);
  std::vector<const FloatBox<Axes>*> ordered;
  for (const auto& place : places) {
    ordered.push_back(blocks[place.block] + place.at);
  }
  return ordered;
}

template<size_t Axes>
void ExpectAllPairs(const std::vector<FloatBox<Axes>>& entries,
                    const std::vector<FloatBox<Axes>>& asked,
                    size_t pairs_at_once) {
  const auto places = InOrder(entries);
  const BoxTree<Axes> tree{static_cast<uint32_t>(entries.size()),
                           [&](uint32_t at) { return *places[at]; },
                           duckdb::Allocator::DefaultAllocator(), irs::Serial};
  std::vector<uint32_t> rows(asked.size());
  absl::c_iota(rows, 0);
  BoxWalk<Axes> walk;
  walk.Begin(tree, asked.data(), rows);
  std::vector<ShapePair> pairs(pairs_at_once);
  std::vector<std::vector<size_t>> found(asked.size());
  uint32_t last_row = 0;
  while (const auto count =
           walk.Next(std::span{pairs}, [](uint32_t) { return false; })) {
    for (const auto& pair : std::span{pairs}.first(count)) {
      EXPECT_LE(last_row, pair.row);
      last_row = pair.row;
      found[pair.row].push_back(
        static_cast<size_t>(places[pair.entry] - entries.data()));
    }
  }
  for (size_t row = 0; row != asked.size(); ++row) {
    std::vector<size_t> expected;
    for (size_t entry = 0; entry != entries.size(); ++entry) {
      if (Meet(entries[entry], asked[row])) {
        expected.push_back(entry);
      }
    }
    absl::c_sort(found[row]);
    ASSERT_EQ(expected, found[row]) << "row " << row;
  }
}

TEST(GeoBoxTree, FindsEveryBoxThatMeets) {
  std::mt19937_64 random{817697818920};
  for (const size_t count : {1, 2, 15, 16, 17, 255, 256, 257, 4097, 10000}) {
    for (const float size : {0.0F, 0.1F, 30.0F}) {
      ExpectAllPairs(RandomBoxes<2>(random, count, 100, size),
                     RandomBoxes<2>(random, 100, 110, 3), 2048);
      ExpectAllPairs(RandomBoxes<3>(random, count, 1, size / 100),
                     RandomBoxes<3>(random, 100, 1, 0.2F), 100);
    }
  }
}

TEST(GeoBoxTree, FindsBoxesWithoutBoundsAndNowhere) {
  std::mt19937_64 random{42};
  auto entries = RandomBoxes<2>(random, 1000, 100, 1);
  entries[3] = FloatBox<2>::Everything();
  entries[500] = {{-kInfinity, 1}, {kInfinity, 2}};
  entries[700] = FloatBox<2>::Nowhere();
  entries[701] = FloatBox<2>::Nowhere();
  std::vector<FloatBox<2>> asked{
    FloatBox<2>::Everything(),
    FloatBox<2>::Nowhere(),
    {{1000, 1.5F}, {1000, 1.5F}},
    {{0, 0}, {0, 0}},
  };
  ExpectAllPairs(entries, asked, 64);
}

TEST(GeoBoxTree, LeavesOutSkippedRows) {
  std::mt19937_64 random{7};
  const auto entries = RandomBoxes<2>(random, 5000, 1, 1);
  const BoxTree<2> tree{static_cast<uint32_t>(entries.size()),
                        [&](uint32_t at) { return entries[at]; },
                        duckdb::Allocator::DefaultAllocator(), irs::Serial};
  const std::vector asked(3, FloatBox<2>::Everything());
  const std::vector<uint32_t> rows{0, 1, 2};
  BoxWalk<2> walk;
  walk.Begin(tree, asked.data(), rows);
  std::vector<ShapePair> pairs(256);
  std::vector<size_t> found(3);
  while (const auto count = walk.Next(std::span{pairs}, [&](uint32_t row) {
    return row == 1 && found[1] != 0;
  })) {
    for (const auto& pair : std::span{pairs}.first(count)) {
      ++found[pair.row];
    }
  }
  EXPECT_EQ(entries.size(), found[0]);
  EXPECT_LT(found[1], entries.size() / 4);
  EXPECT_EQ(entries.size(), found[2]);
}

double WidthOfLeaves(std::span<const FloatBox<2>* const> places) {
  double width = 0;
  for (size_t at = 0; at < places.size(); at += BoxTree<2>::kFanout) {
    auto leaf = FloatBox<2>::Nothing();
    for (const auto* box : places.subspan(
           at, std::min<size_t>(places.size() - at, BoxTree<2>::kFanout))) {
      leaf.Add(*box);
    }
    width += leaf.high[0] - leaf.low[0] + leaf.high[1] - leaf.low[1];
  }
  return width;
}

template<size_t Axes>
double SquaredGap(const FloatBox<Axes>& left, const FloatBox<Axes>& right) {
  double sum = 0;
  for (size_t axis = 0; axis != Axes; ++axis) {
    const auto gap = std::max({0., double{left.low[axis]} - right.high[axis],
                               double{right.low[axis]} - left.high[axis]});
    sum += gap * gap;
  }
  return sum;
}

template<size_t Axes>
void ExpectNearest(const std::vector<FloatBox<Axes>>& entries,
                   const FloatBox<Axes>& asked, const NearestAsk& ask) {
  const auto places = InOrder(entries);
  const BoxTree<Axes> tree{static_cast<uint32_t>(entries.size()),
                           [&](uint32_t at) { return *places[at]; },
                           duckdb::Allocator::DefaultAllocator(), irs::Serial};
  std::vector<double> gaps;
  for (const auto& entry : entries) {
    const auto gap = SquaredGap(entry, asked);
    if (entry.low[0] != kInfinity && gap > ask.above && gap <= ask.farthest) {
      gaps.push_back(gap);
    }
  }
  absl::c_sort(gaps);
  const bool has_enough = gaps.size() >= ask.entries;
  if (has_enough) {
    gaps.erase(absl::c_upper_bound(gaps, gaps[ask.entries - 1]), gaps.end());
  }
  NearestWalk<Axes> walk;
  walk.Find(
    tree, asked, ask,
    [&](uint32_t entry, double) {
      return SquaredGap(*places[entry], asked);
    },
    [](double gap) { return gap; });
  std::vector<double> found;
  for (const auto& [gap, entry] : walk.Found()) {
    EXPECT_EQ(gap, SquaredGap(*places[entry], asked));
    found.push_back(gap);
  }
  absl::c_sort(found);
  EXPECT_EQ(gaps, found);
  EXPECT_EQ(has_enough, walk.FoundEnough(ask));
}

TEST(GeoNearestWalk, FindsWhatASortFinds) {
  std::mt19937_64 random{817697818920};
  for (const size_t count : {1, 5, 16, 17, 300, 5000}) {
    for (const float size : {0.0F, 3.0F}) {
      auto entries = RandomBoxes<2>(random, count, 100, size);
      const auto in_space = RandomBoxes<3>(random, count, 1, size / 100);
      if (count > 10) {
        entries[3] = FloatBox<2>::Nowhere();
        entries[4] = FloatBox<2>::Everything();
        entries[5] = entries[6];
      }
      for (const auto& asked : RandomBoxes<2>(random, 20, 110, size)) {
        for (const size_t wanted : {1, 2, 10, 1000}) {
          ExpectNearest(entries, asked, {.entries = wanted});
          ExpectNearest(entries, asked, {.entries = wanted, .above = 9});
          ExpectNearest(entries, asked, {.entries = wanted, .farthest = 25});
        }
      }
      for (const auto& asked : RandomBoxes<3>(random, 20, 1, 0.1F)) {
        ExpectNearest(in_space, asked, {.entries = 3});
      }
    }
  }
}

TEST(GeoNearestWalk, FindsAllThatAreEquallyFar) {
  std::vector<FloatBox<2>> entries;
  for (int x = -20; x <= 20; ++x) {
    for (int y = -20; y <= 20; ++y) {
      entries.push_back({{static_cast<float>(x), static_cast<float>(y)},
                         {static_cast<float>(x), static_cast<float>(y)}});
    }
  }
  const FloatBox<2> center{{0, 0}, {0, 0}};
  for (const size_t wanted : {1, 2, 5, 6, 9, 10, 100}) {
    ExpectNearest(entries, center, {.entries = wanted});
  }
}

TEST(GeoBoxOrder, StaysTightBesideFarShapes) {
  std::mt19937_64 random{11};
  const auto near = RandomBoxes<2>(random, 20000, 1, 0);
  auto places = InOrder(near);
  const auto width = WidthOfLeaves(places);
  EXPECT_LT(width, 20000 / 16 * 0.2);

  auto with_far = near;
  for (int power = 3; power != 38; ++power) {
    const auto far = static_cast<float>(std::pow(10.0, power));
    with_far.push_back({{far, -far}, {far, -far}});
  }
  with_far.push_back(FloatBox<2>::Everything());
  places = InOrder(with_far);
  const irs::containers::FlatHashSet<const FloatBox<2>*> all{places.begin(),
                                                             places.end()};
  EXPECT_EQ(with_far.size(), all.size());
  std::erase_if(places, [](const FloatBox<2>* box) {
    return !(std::abs(box->low[0]) <= 1);
  });
  EXPECT_LT(WidthOfLeaves(places), 1.2 * width);
}

TEST(GeoBoxOrder, PutsManyShapesInOrderByTasks) {
  std::mt19937_64 random{12};
  auto boxes = RandomBoxes<2>(random, 300000, 100, 0);
  std::fill_n(boxes.begin() + 1000, 50000, boxes[0]);
  std::fill_n(boxes.begin() + 100000, 3000, FloatBox<2>::Nowhere());
  size_t most_tasks = 0;
  const auto places =
    InOrder(boxes, [&](size_t count, absl::FunctionRef<void(size_t)> body) {
      most_tasks = std::max(most_tasks, count);
      for (size_t task = count; task-- != 0;) {
        body(task);
      }
    });
  EXPECT_LT(1, most_tasks);
  auto seen = places;
  absl::c_sort(seen);
  EXPECT_EQ(seen.end(), absl::c_adjacent_find(seen));
  EXPECT_LT(WidthOfLeaves(std::span{places}.first(290000)), 300000 / 16 * 5.0);
}

template<typename Cell>
void ExpectCurveWithoutJumps(Cell first_column, Cell first_row) {
  constexpr Cell kSide = 64;
  using Code = decltype(irs::geo::HilbertCode(Cell{}, Cell{}));
  struct Step {
    Code code;
    int64_t column;
    int64_t row;
  };
  std::vector<Step> steps;
  for (Cell column = 0; column != kSide; ++column) {
    for (Cell row = 0; row != kSide; ++row) {
      const auto x = static_cast<Cell>(first_column + column);
      const auto y = static_cast<Cell>(first_row + row);
      steps.push_back({irs::geo::HilbertCode(x, y), x, y});
    }
  }
  absl::c_sort(steps, [](const Step& left, const Step& right) {
    return left.code < right.code;
  });
  for (size_t at = 1; at != steps.size(); ++at) {
    EXPECT_EQ(steps[at - 1].code + 1, steps[at].code);
    EXPECT_EQ(1, std::abs(steps[at].column - steps[at - 1].column) +
                   std::abs(steps[at].row - steps[at - 1].row));
  }
}

TEST(GeoHilbertCurve, NeighboursOnTheCurveAreNeighboursInThePlane) {
  ExpectCurveWithoutJumps<uint16_t>(0, 0);
  ExpectCurveWithoutJumps<uint16_t>(64 * 100, 64 * 777);
  ExpectCurveWithoutJumps<uint32_t>(0, 0);
  ExpectCurveWithoutJumps<uint32_t>(64U * 50000000, 64U * 1234567);
  ExpectCurveWithoutJumps<uint32_t>(0xFFFFFFC0, 0xFFFFFFC0);
}

TEST(GeoPointsOnGlobe, AreExactToTheLastDigits) {
  std::mt19937_64 random{180};
  std::uniform_real_distribution<double> part{-1, 1};
  std::vector<Point> degrees;
  for (int at = 0; at != 10000; ++at) {
    const auto size = std::pow(10, part(random) * 4 - 4);
    degrees.push_back({part(random) * 180, part(random) * 90});
    degrees.push_back({part(random) * size, part(random) * size});
    degrees.push_back({90 * std::round(part(random) * 2) + part(random) * size,
                       45 * std::round(part(random)) + part(random) * size});
  }
  std::vector<S2Point> points(degrees.size());
  irs::geo::PointsAt(degrees, points.data());
  long double worst = 0;
  for (size_t at = 0; at != degrees.size(); ++at) {
    ASSERT_EQ(irs::geo::PointAt(degrees[at]), points[at]);
    constexpr auto kPerDegree = std::numbers::pi_v<long double> / 180;
    const auto x = degrees[at].x * kPerDegree;
    const auto y = degrees[at].y * kPerDegree;
    worst =
      std::max({worst, std::abs(std::cos(y) * std::cos(x) - points[at].x()),
                std::abs(std::cos(y) * std::sin(x) - points[at].y()),
                std::abs(std::sin(y) - points[at].z())});
  }
  EXPECT_LT(worst, 3e-16);
}

TEST(GeoPointsOnGlobe, KeepTheAxesExact) {
  for (const auto turn : {0, 360, -360, 720}) {
    EXPECT_EQ((S2Point{1, 0, 0}), irs::geo::PointAt({0.0 + turn, 0}));
    EXPECT_EQ((S2Point{0, 1, 0}), irs::geo::PointAt({90.0 + turn, 0}));
    EXPECT_EQ((S2Point{-1, 0, 0}), irs::geo::PointAt({180.0 + turn, 0}));
    EXPECT_EQ((S2Point{-1, 0, 0}), irs::geo::PointAt({-180.0 + turn, 0}));
    EXPECT_EQ((S2Point{0, -1, 0}), irs::geo::PointAt({-90.0 + turn, 0}));
    EXPECT_EQ((S2Point{0, 0, 1}), irs::geo::PointAt({12.0 + turn, 90}));
    EXPECT_EQ((S2Point{0, 0, -1}), irs::geo::PointAt({12.0 + turn, -90}));
  }
  const auto axis = irs::geo::PointAt({180, 0});
  EXPECT_FALSE(std::signbit(axis.y()) || std::signbit(axis.z()));
}

TEST(GeoBoxInSpace, HoldsTheWholeShape) {
  std::mt19937_64 random{817};
  std::uniform_real_distribution<double> part{0, 1};
  const auto holds = [](const FloatBox<3>& box, const S2Point& point) {
    bool inside = true;
    for (int axis = 0; axis != 3; ++axis) {
      inside &= box.low[axis] <= point[axis] && point[axis] <= box.high[axis];
    }
    return inside;
  };
  duckdb::StringHeap heap;
  irs::geo::ShapeWriter writer{heap};
  for (int round = 0; round != 3000; ++round) {
    const Point center{part(random) * 360 - 180,
                       std::asin(part(random) * 2 - 1) / irs::geo::kRadian};
    const auto size = std::pow(10, part(random) * 5 - 3);
    std::vector<Point> line;
    for (int at = 0; at != 5; ++at) {
      line.push_back(
        {std::remainder(center.x + (part(random) - 0.5) * size, 360),
         std::clamp(center.y + (part(random) - 0.5) * size, -90.0, 90.0)});
    }
    const bool closed = round % 2 == 0;
    if (closed) {
      line.push_back(line.front());
    }
    const irs::geo::GeometryRow row{[&] {
      if (!closed) {
        return writer.Line(line);
      }
      writer.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
      writer.Part(irs::geo::VerticesOf(line));
      return writer.Finish();
    }()};
    irs::geo::SphereBox around;
    row.Read(around);
    const auto box = irs::geo::BoxInSpace(around.Extent());
    for (size_t at = 1; at != line.size(); ++at) {
      const auto from = irs::geo::PointAt(line[at - 1]);
      const auto to = irs::geo::PointAt(line[at]);
      for (const auto along : {0.0, 0.25, 0.5, 0.75, 1.0}) {
        const auto point = ((1 - along) * from + along * to);
        if (point.Norm2() > 1e-6) {
          EXPECT_TRUE(holds(box, point.Normalize())) << round;
        }
      }
    }
    if (!closed) {
      continue;
    }
    irs::geo::GlobeShape shape;
    shape.Read(row);
    for (int axis = 0; axis != 6; ++axis) {
      S2Point end{0, 0, 0};
      end[axis / 2] = axis % 2 == 0 ? 1 : -1;
      if (shape.Contains(end)) {
        EXPECT_TRUE(holds(box, end)) << round;
      }
    }
  }
}

}  // namespace
