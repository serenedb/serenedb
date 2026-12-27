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
#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>
#include <gtest/gtest.h>

#include <iresearch/spatial/modules/boost/boost_geometry.hpp>

#include "connector/cartesian_covering.hpp"

namespace sdb::connector {
namespace {

using duckdb::BoostGeometry;
using duckdb::BoostLinestring;
using duckdb::BoostPoint;
using duckdb::BoostPolygon;

inline constexpr CartesianOptions kCartesian{};

bool Candidate(const BoostGeometry& indexed, const BoostGeometry& query,
               const CartesianOptions& options) {
  const auto left = CartesianTerms(
    CoverCartesianGeometry(indexed, options, false), options.hilbert, false);
  auto right = CartesianTerms(CoverCartesianGeometry(query, options),
                              options.hilbert, true);
  absl::c_sort(right);
  return absl::c_any_of(left, [&](const std::string& term) {
    return absl::c_binary_search(right, term);
  });
}

BoostPolygon Polygon(std::string_view wkt) {
  BoostPolygon result;
  duckdb::bg::read_wkt(std::string{wkt}, result);
  duckdb::bg::correct(result);
  return result;
}

TEST(CartesianCovering, ThinShapesAndBoundaries) {
  const BoostGeometry line{BoostLinestring{{-1e6, 0}, {1e6, 0}}};
  const BoostGeometry thin{
    Polygon("POLYGON((0 0,1000 1000,1000 1000.000001,0 0.000001,0 0))")};
  for (bool hilbert : {false, true}) {
    for (uint32_t budget : {1, 4, 64}) {
      const CartesianOptions options{
        .max_cells = budget,
        .hilbert = hilbert,
      };
      for (double x : {-1e6, 0.0, 1e6}) {
        EXPECT_TRUE(Candidate(line, BoostGeometry{BoostPoint{x, 0}}, options));
      }
      for (double x : {0.0, 500.0, 1000.0}) {
        EXPECT_TRUE(Candidate(thin, BoostGeometry{BoostPoint{x, x}}, options));
      }
      EXPECT_LE(CoverCartesianGeometry(thin, options).size(), budget);
    }
  }
}

TEST(CartesianCovering, KeepsContactsWithinPredicateTolerance) {
  const BoostGeometry origin{BoostPoint{0, 0}};
  const BoostGeometry line{BoostLinestring{{0, 0}, {1e-8, 1e-8}}};
  const auto check = [&](const BoostGeometry& a, const BoostGeometry& b) {
    ASSERT_TRUE(
      duckdb::EvalPredicate(duckdb::BoostPredicate::INTERSECTS, a, b));
    for (bool hilbert : {false, true}) {
      const CartesianOptions options{.hilbert = hilbert};
      EXPECT_TRUE(Candidate(a, b, options));
      EXPECT_TRUE(Candidate(b, a, options));
    }
  };
  EXPECT_EQ(CoverCartesianGeometry(origin, kCartesian, false).size(), 1);
  check(origin, BoostGeometry{BoostPoint{1e-16, 0}});
  check(line, BoostGeometry{BoostPoint{7.5e-9, 5e-9}});
}

TEST(CartesianCovering, HolesAndRecheck) {
  const BoostGeometry ring{
    Polygon("POLYGON((-10 -10,-10 10,10 10,10 -10,-10 -10),(-1 -1,1 -1,1 1,-1 "
            "1,-1 -1))")};
  const BoostGeometry hole{BoostPoint{0, 0}};
  const BoostGeometry edge{BoostPoint{1, 0}};
  EXPECT_TRUE(Candidate(ring, edge, kCartesian));
  EXPECT_FALSE(
    duckdb::EvalPredicate(duckdb::BoostPredicate::INTERSECTS, ring, hole));
  EXPECT_TRUE(Candidate(ring, hole,
                        CartesianOptions{
                          .max_level = 0,
                          .max_cells = 1,
                        }));
}

TEST(CartesianCovering, SharedAncestorsAreEmittedOnce) {
  const BoostGeometry line{BoostLinestring{{0, 0}, {1024, 1024}}};
  for (bool hilbert : {false, true}) {
    for (uint32_t level : {0, 1, 17, 63, 64}) {
      const CartesianOptions options{.max_level = level, .hilbert = hilbert};
      const auto cells = CoverCartesianGeometry(line, options);
      ASSERT_FALSE(cells.empty());
      for (bool query : {false, true}) {
        auto terms = CartesianTerms(cells, hilbert, query);
        std::vector<std::string> expected;
        for (const auto& cell : cells) {
          const auto single =
            CartesianTerms(std::span{&cell, 1}, hilbert, query);
          EXPECT_EQ(single.size(), cell.level + (query ? 2 : 1));
          expected.insert(expected.end(), single.begin(), single.end());
        }
        absl::c_sort(expected);
        expected.erase(std::ranges::unique(expected).begin(), expected.end());
        absl::c_sort(terms);
        EXPECT_EQ(terms, expected);
      }
    }
  }
}

TEST(CartesianCovering, DifferentBudgetsKeepIntersectionsInBothOrders) {
  const BoostGeometry line{BoostLinestring{{-100, -1}, {100, 1}}};
  const BoostGeometry point{BoostPoint{0, 0}};
  for (bool hilbert : {false, true}) {
    const auto coarse = CoverCartesianGeometry(line, {.max_cells = 1});
    const auto fine = CoverCartesianGeometry(point, kCartesian);
    for (bool query : {false, true}) {
      const auto left = CartesianTerms(coarse, hilbert, query);
      const auto right = CartesianTerms(fine, hilbert, !query);
      EXPECT_TRUE(absl::c_any_of(left, [&](const auto& term) {
        return absl::c_linear_search(right, term);
      }));
    }
  }
}

TEST(CartesianCovering, DegenerateInvalidAndHugeShapes) {
  const BoostGeometry degenerate{BoostLinestring{{1, 1}, {1, 1}}};
  const BoostGeometry crossed{Polygon("POLYGON((0 0,2 2,0 2,2 0,0 0))")};
  const BoostGeometry huge{
    Polygon("POLYGON((-1e200 -1e200,-1e200 1e200,1e200 1e200,1e200 "
            "-1e200,-1e200 -1e200))")};
  for (const auto* geometry : {&degenerate, &crossed, &huge}) {
    const auto cover = CoverCartesianGeometry(*geometry, kCartesian);
    ASSERT_FALSE(cover.empty());
    EXPECT_TRUE(
      Candidate(*geometry, BoostGeometry{BoostPoint{1, 1}}, kCartesian));
  }
  EXPECT_TRUE(
    CoverCartesianGeometry(BoostGeometry{BoostLinestring{}}, kCartesian)
      .empty());
}

TEST(CartesianCovering, PrunesSeparatedThinShapes) {
  const BoostGeometry diagonal{BoostLinestring{{100, 100}, {200, 200}}};
  const CartesianOptions options{.max_cells = 128};
  EXPECT_FALSE(
    Candidate(diagonal, BoostGeometry{BoostPoint{105, 195}}, options));
  EXPECT_TRUE(
    Candidate(diagonal, BoostGeometry{BoostPoint{150, 150}}, options));
}

TEST(CartesianCovering, DoesNotSpendBudgetOnSubnormalStrips) {
  const BoostGeometry query{BoostPoint{512, 512}};
  size_t candidates = 0;
  for (uint32_t id = 0; id < 32; ++id) {
    const auto x = static_cast<double>(id * 32);
    const BoostGeometry line{BoostLinestring{{x, 0}, {x + 1024, 1024}}};
    const auto candidate = Candidate(line, query, kCartesian);
    if (id == 0) {
      EXPECT_TRUE(candidate);
    }
    candidates += candidate;
  }
  EXPECT_LT(candidates, 17);
}

TEST(CartesianCovering, ManyOverlappingEdgesKeepCandidates) {
  const auto far = 512 + std::ldexp(1.0, -31);
  BoostLinestring line;
  for (uint32_t i = 0; i <= 1200; ++i) {
    line.emplace_back(i % 2 ? far : 512.0, 512.0);
  }
  const BoostGeometry shape{line};
  const CartesianOptions options{.max_cells = 128};
  EXPECT_GT(CoverCartesianGeometry(shape, options).size(), 1);
  for (const double x : {512.0, 512 + std::ldexp(1.0, -33), far}) {
    EXPECT_TRUE(Candidate(shape, BoostGeometry{BoostPoint{x, 512}}, options));
  }
  EXPECT_FALSE(Candidate(shape, BoostGeometry{BoostPoint{513, 512}}, options));
}

TEST(CartesianCovering, NonfiniteVerticesCoverTheWholeDomain) {
  for (const double bad : {INFINITY, -INFINITY, NAN}) {
    const BoostGeometry line{BoostLinestring{{0, 0}, {1, bad}}};
    const auto cover = CoverCartesianGeometry(line, kCartesian);
    ASSERT_EQ(cover.size(), 1);
    EXPECT_EQ(cover.front().level, 0);
    EXPECT_TRUE(
      Candidate(line, BoostGeometry{BoostPoint{1e6, -1e6}}, kCartesian));
  }
}

BoostPolygon Square(const BoostPoint& center, double half, double hole) {
  BoostPolygon square;
  const auto ring = [&](double size) {
    return std::vector<BoostPoint>{
      {center.x() - size, center.y() - size},
      {center.x() - size, center.y() + size},
      {center.x() + size, center.y() + size},
      {center.x() + size, center.y() - size},
      {center.x() - size, center.y() - size},
    };
  };
  for (const auto& vertex : ring(half)) {
    square.outer().emplace_back(vertex);
  }
  if (hole > 0) {
    auto& inner = square.inners().emplace_back();
    for (const auto& vertex : ring(half * hole)) {
      inner.emplace_back(vertex);
    }
  }
  duckdb::bg::correct(square);
  return square;
}

TEST(CartesianCovering, RandomShapesHaveNoFalseNegatives) {
  absl::random_internal::pcg32_oneseq_engine random{1137};
  for (const double scale : {1e-3, 1.0, 1e6}) {
    const auto point = [&] {
      return BoostPoint{absl::Uniform<double>(random, -scale, scale),
                        absl::Uniform<double>(random, -scale, scale)};
    };
    std::vector<BoostGeometry> shapes;
    std::vector<BoostGeometry> queries;
    for (uint32_t i = 0; i < 8; ++i) {
      const auto a = point();
      const auto b = point();
      const auto c = point();
      shapes.emplace_back(BoostLinestring{a, b, c});
      BoostPolygon triangle;
      triangle.outer() = {a, b, c, a};
      duckdb::bg::correct(triangle);
      shapes.emplace_back(triangle);
      shapes.emplace_back(a);
      shapes.emplace_back(BoostLinestring{a, BoostPoint{a.x(), c.y()}});
      const auto half = std::abs(b.x() - a.x()) / 2;
      shapes.emplace_back(Square(a, half, 0.5));
      shapes.emplace_back(duckdb::BoostMultiPolygon{
        Square(a, half / 4, 0),
        Square(b, half / 4, 0.5),
      });
      shapes.emplace_back(std::vector<duckdb::BoostSingle>{
        c,
        BoostLinestring{a, b},
        Square(b, half / 2, 0.5),
      });
      for (const auto& vertex : {
             a,
             b,
             c,
             BoostPoint{a.x(), c.y()},
             BoostPoint{a.x() + half / 2, a.y()},
             BoostPoint{a.x() + half * 3 / 4, a.y() - half / 4},
           }) {
        queries.emplace_back(vertex);
      }
    }
    queries.insert(queries.end(), shapes.begin(), shapes.end());
    for (const bool hilbert : {false, true}) {
      for (const uint32_t budget : {1, 8, 64}) {
        const CartesianOptions options{
          .max_cells = budget,
          .hilbert = hilbert,
        };
        std::vector<std::vector<std::string>> query_terms;
        for (const auto& query : queries) {
          query_terms.emplace_back(CartesianTerms(
            CoverCartesianGeometry(query, options), options.hilbert, true));
          absl::c_sort(query_terms.back());
        }
        for (const auto& shape : shapes) {
          const auto indexed =
            CartesianTerms(CoverCartesianGeometry(shape, options, false),
                           options.hilbert, false);
          for (size_t q = 0; q < queries.size(); ++q) {
            if (duckdb::EvalPredicate(duckdb::BoostPredicate::INTERSECTS, shape,
                                      queries[q])) {
              EXPECT_TRUE(absl::c_any_of(indexed, [&](const auto& term) {
                return absl::c_binary_search(query_terms[q], term);
              }));
            }
          }
        }
      }
    }
  }
}

TEST(CartesianCovering, FiniteCoordinateScales) {
  for (double scale : {1e-300, 1e-150, 1.0, 1e100, 1e200}) {
    const BoostGeometry line{BoostLinestring{{-scale, -scale}, {scale, scale}}};
    const BoostGeometry point{BoostPoint{scale / 2, scale / 2}};
    if (duckdb::EvalPredicate(duckdb::BoostPredicate::INTERSECTS, line,
                              point)) {
      EXPECT_TRUE(Candidate(line, point, kCartesian)) << scale;
    }
  }
}

}  // namespace
}  // namespace sdb::connector
