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
#include <gtest/gtest.h>
#include <s2/s2cell_union.h>
#include <s2/s2latlng.h>
#include <s2/s2loop.h>
#include <s2/s2polygon.h>
#include <s2/s2region_coverer.h>
#include <s2/s2region_term_indexer.h>
#include <s2/s2shape_index_region.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/search/terms/geo.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace {

using duckdb::LogicalTypeId;
using irs::analysis::GeoJsonTokenizer;
using irs::analysis::GeoPointTokenizer;
using irs::analysis::Tokenizer;
using irs::geo::GeoOptions;
using irs::geo::StoredCells;
using Coding = GeoJsonTokenizer::Coding;
using Type = GeoJsonTokenizer::Type;
using Terms = std::vector<std::string>;

constexpr GeoOptions kVariants[] = {
  {},
  {.max_cells = 8,
   .min_level = 2,
   .max_level = 20,
   .level_mod = 2,
   .optimize_for_space = true},
  {.max_cells = 30, .min_level = 6, .max_level = 24, .level_mod = 3},
};

std::string Blob(std::string_view wkt) {
  duckdb::StringHeap heap;
  duckdb::string_t blob;
  std::string error;
  EXPECT_TRUE(duckdb::Geometry::TryFromString(duckdb::string_t::Unsafe(wkt),
                                              blob, heap, error))
    << wkt << ": " << error;
  return blob.GetString();
}

Tokenizer::ptr GeoJson(const GeoJsonTokenizer::Options& options = {},
                       LogicalTypeId input = LogicalTypeId::VARCHAR) {
  return GeoJsonTokenizer::Make(options, tests::MakeCtx(input));
}

struct Analysis {
  Terms terms;
  std::string store;
};

Analysis Analyze(Tokenizer& tokenizer, std::string_view value) {
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{tokenizer.Traits()};
  EXPECT_TRUE(
    analyzer.Analyze(tokenizer, duckdb::string_t::Unsafe(value), tokens));
  Analysis analysis;
  for (const auto& term : tokens.terms()) {
    analysis.terms.push_back(term.GetString());
  }
  analysis.store = irs::ViewCast<char>(tokens.store());
  return analysis;
}

struct RejectedDocs final : irs::RejectSink {
  void OnReject(irs::doc_id_t doc) final { docs.push_back(doc); }

  std::vector<irs::doc_id_t> docs;
};

std::vector<Terms> FillColumn(Tokenizer& tokenizer,
                              std::span<const std::string> values,
                              irs::RejectSink* rejects = nullptr) {
  std::vector<duckdb::string_t> column;
  for (const auto& value : values) {
    column.push_back(tests::ToStringT(value));
  }
  std::vector<Terms> rows(values.size());
  tests::FnTokenSink sink{
    irs::TokenLayout::TermsPos, [&](irs::TokenBatch& batch, irs::DocRuns runs) {
      uint32_t token = 0;
      for (const auto& run : runs) {
        for (uint32_t i = 0; i != run.ntokens; ++i) {
          rows[run.doc - 1].push_back(batch.terms[token++].GetString());
        }
      }
    }};
  sink.writer.BindRejects(rejects);
  tests::FillColumn(tokenizer, column, 1, sink.writer, sink.layout);
  sink.writer.Finish();
  return rows;
}

Terms InBytes(const Terms& s2_terms, std::string_view prefix = {}) {
  Terms terms;
  for (std::string_view term : s2_terms) {
    term.remove_prefix(prefix.size());
    const bool covers = term.starts_with('$');
    if (covers) {
      term.remove_prefix(1);
    }
    terms.push_back(
      irs::geo_terms::Term(prefix, S2CellId::FromToken(term), covers, '$'));
  }
  return terms;
}

Terms PointTerms(const GeoOptions& options, const S2Point& point) {
  return InBytes(
    S2RegionTermIndexer{options.Cells(true)}.GetIndexTerms(point, {}));
}

struct Place {
  double latitude;
  double longitude;
};

std::vector<Place> Places(size_t count) {
  std::mt19937_64 random{42};
  std::uniform_real_distribution<double> latitude{-90, 90};
  std::uniform_real_distribution<double> longitude{-180, 180};
  std::vector<Place> places{{0, 0}, {90, 0}, {-90, 12}, {1, 179.5}};
  while (places.size() != count) {
    places.push_back({latitude(random), longitude(random)});
  }
  return places;
}

S2Point PointOf(const Place& place) {
  return S2LatLng::FromDegrees(place.latitude, place.longitude).ToPoint();
}

std::string Number(double value) { return absl::StrFormat("%.17g", value); }

constexpr std::string_view kNoShapes[] = {
  "",
  "nothing",
  "null",
  "{}",
  "[]",
  "[1]",
  "[1,2,3]",
  R"(["1","2"])",
  R"({"type":"Point"})",
  R"({"type":"Point","coordinates":3})",
  R"({"type":"Point","coordinates":["1","2"]})",
  R"({"type":"Circle","coordinates":[1,2]})",
  R"({"type":"Polygon","coordinates":[1,2]})",
  R"({"lat":1,"lng":2})",
};

}  // namespace

TEST(GeoTokenizerTest, ChecksItsOptions) {
  const auto refuses = [](const GeoOptions& options, std::string_view name) {
    for (const bool points : {false, true}) {
      try {
        points ? GeoPointTokenizer::Make({.options = options}, tests::MakeCtx())
               : GeoJson({.options = options});
        ADD_FAILURE() << name;
      } catch (const irs::SqlException& e) {
        EXPECT_NE(std::string_view{e.what()}.find(name), std::string_view::npos)
          << e.what();
      }
    }
  };
  refuses({.max_cells = -1}, "max_cells");
  refuses({.min_level = -1}, "min_level");
  refuses({.min_level = 31, .max_level = 31}, "min_level");
  refuses({.max_level = 31}, "max_level");
  refuses({.min_level = 9, .max_level = 8}, "min_level");
  refuses({.level_mod = 0}, "level_mod");
  refuses({.level_mod = 4}, "level_mod");
  for (const auto& options : kVariants) {
    EXPECT_NO_THROW(GeoJson({.options = options}));
  }
  EXPECT_THROW(GeoPointTokenizer::Make({.latitude = {"lat"}}, tests::MakeCtx()),
               irs::SqlException);
  EXPECT_THROW(
    GeoPointTokenizer::Make({.longitude = {"lng"}}, tests::MakeCtx()),
    irs::SqlException);
}

TEST(GeoTokenizerTest, StoresShapesOnlyWhenAsked) {
  for (const auto type : {Type::Shape, Type::Centroid, Type::Point}) {
    EXPECT_FALSE(GeoJson({.type = type})->Traits().store);
    EXPECT_TRUE(GeoJson({.type = type, .coding = Coding::Wkb})->Traits().store);
  }
  const auto traits = GeoPointTokenizer::Make({}, tests::MakeCtx())->Traits();
  EXPECT_FALSE(traits.store || traits.explicit_pos || traits.unique ||
               traits.offsets);
}

TEST(GeoTokenizerTest, PointsHaveOneCellPerLevel) {
  for (const auto& options : kVariants) {
    const auto geojson = GeoJson({.options = options});
    const auto of_points = GeoJson({.options = options, .type = Type::Point});
    const auto geography =
      GeoJson({.options = options}, LogicalTypeId::GEOGRAPHY);
    const auto pairs =
      GeoPointTokenizer::Make({.options = options}, tests::MakeCtx());
    const auto fields = GeoPointTokenizer::Make(
      {.options = options, .latitude = {"lat"}, .longitude = {"lng"}},
      tests::MakeCtx());
    const auto nested = GeoPointTokenizer::Make({.options = options,
                                                 .latitude = {"at", "lat"},
                                                 .longitude = {"at", "lng"}},
                                                tests::MakeCtx());
    for (const auto& place : Places(256)) {
      const auto lat = Number(place.latitude);
      const auto lng = Number(place.longitude);
      SCOPED_TRACE(absl::StrCat(lat, " ", lng));
      const auto expected = PointTerms(options, PointOf(place));
      const auto text =
        absl::StrCat(R"({"type":"Point","coordinates":[)", lng, ",", lat, "]}");
      EXPECT_EQ(expected, Analyze(*geojson, text).terms);
      EXPECT_EQ(expected, Analyze(*of_points, text).terms);
      EXPECT_EQ(
        expected,
        Analyze(*geojson, absl::StrCat(" [", lng, ", ", lat, "]")).terms);
      EXPECT_EQ(
        expected,
        Analyze(*geography, Blob(absl::StrCat("POINT(", lng, " ", lat, ")")))
          .terms);
      EXPECT_EQ(
        expected,
        Analyze(*pairs, absl::StrCat(" [ ", lat, " ,\t", lng, "]\n")).terms);
      EXPECT_EQ(expected,
                Analyze(*fields, absl::StrCat(R"({"x":[1],"lng":)", lng,
                                              R"(,"lat":)", lat, "}"))
                  .terms);
      EXPECT_EQ(expected,
                Analyze(*nested, absl::StrCat(R"({"at":{"lat":)", lat,
                                              R"(,"lng":)", lng, "}}"))
                  .terms);
    }
  }
}

TEST(GeoTokenizerTest, TheAntimeridianIsOnePlace) {
  const auto terms = [](std::string_view wkt) {
    return Analyze(*GeoJson({}, LogicalTypeId::GEOGRAPHY), Blob(wkt)).terms;
  };
  EXPECT_EQ(terms("POINT(180 7)"), terms("POINT(-180 7)"));
  EXPECT_EQ(terms("LINESTRING(180 7, 180 9)"),
            terms("LINESTRING(-180 7, 180 9)"));
  EXPECT_EQ(terms("POINT(5 90)"), terms("POINT(-70 90)"));
}

TEST(GeoTokenizerTest, ShapesHaveTheCellsOfTheirCovering) {
  constexpr std::string_view kInside[] = {
    "POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))",
    "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))",
    "MULTIPOLYGON(((0 0, 9 0, 9 9, 0 9, 0 0)), ((20 0, 21 0, 21 1, 20 0)))",
  };
  constexpr std::string_view kOutside[] = {
    "LINESTRING(0 0, 0 9, 9 9, 9 0)",
    "MULTIPOLYGON(((0 0, 9 0, 9 9, 0 0)), ((40 0, 49 0, 49 9, 40 0)))",
    "MULTIPOINT(0 0, 10 0, 20 5)",
    "POLYGON((0 0, 9 0, 9 9, 0 9, 0 0), (1 1, 8 1, 8 8, 1 8, 1 1))",
  };
  for (const auto& options : kVariants) {
    const auto tokenizer =
      GeoJson({.options = options}, LogicalTypeId::GEOGRAPHY);
    const auto expect = [&](std::string_view wkt, bool holds_centroid) {
      SCOPED_TRACE(wkt);
      const auto blob = Blob(wkt);
      irs::geo::GlobeShape shape;
      shape.Read(irs::geo::GeometryRow{duckdb::string_t::Unsafe(blob)});
      auto expected =
        InBytes(S2RegionTermIndexer{options.Cells(false)}.GetIndexTerms(
          MakeS2ShapeIndexRegion(&shape.Index()), {}));
      const auto terms = Analyze(*tokenizer, blob).terms;
      ASSERT_GE(terms.size(), expected.size());
      const Terms covering{
        terms.begin(),
        terms.begin() + static_cast<std::ptrdiff_t>(expected.size())};
      EXPECT_EQ(expected, covering);
      const size_t levels =
        (options.max_level - options.min_level) / options.level_mod + 1;
      EXPECT_EQ(terms.size() - expected.size(), holds_centroid ? 0 : levels);
    };
    for (const auto wkt : kInside) {
      expect(wkt, true);
    }
    for (const auto wkt : kOutside) {
      expect(wkt, false);
    }
  }
}

TEST(GeoTokenizerTest, AGeometryHasCellsOfThePlane) {
  for (const auto& options : kVariants) {
    const auto tokenizer =
      GeoJson({.options = options}, LogicalTypeId::GEOMETRY);
    for (const irs::geo::Point point :
         {irs::geo::Point{1, 2}, irs::geo::Point{391390, 5817855},
          irs::geo::Point{-1e300, 1e9}}) {
      const auto blob = Blob(
        absl::StrCat("POINT(", Number(point.x), " ", Number(point.y), ")"));
      const auto cell = irs::geo::PlaneCells::At(
        irs::geo::PlaneCells::ScaleOf(irs::geo::Box::Of(point, point)), point);
      auto expected = PointTerms(options, cell.ToPoint());
      const auto terms = Analyze(*tokenizer, blob).terms;
      ASSERT_GE(terms.size(), expected.size());
      EXPECT_TRUE(std::equal(expected.begin(), expected.end(), terms.begin()));
    }
  }
}

TEST(GeoTokenizerTest, TypeReducesAShape) {
  constexpr std::string_view kLine =
    R"({"type":"LineString","coordinates":[[0,0],[0,2]]})";
  constexpr std::string_view kPoint =
    R"({"type":"Point","coordinates":[3,4,5]})";
  const auto of = [](Type type, std::string_view text) {
    return Analyze(*GeoJson({.type = type, .coding = Coding::Wkb}), text);
  };
  EXPECT_EQ(of(Type::Shape, kLine).store, Blob("LINESTRING(0 0, 0 2)"));
  EXPECT_EQ(of(Type::Shape, kPoint).store, Blob("POINT Z(3 4 5)"));
  EXPECT_EQ(of(Type::Centroid, kLine).terms,
            PointTerms({}, S2LatLng::FromDegrees(1, 0).ToPoint()));
  EXPECT_EQ(of(Type::Centroid, kPoint).store, Blob("POINT Z(3 4 5)"));
  EXPECT_EQ(of(Type::Point, kPoint).store, Blob("POINT Z(3 4 5)"));

  const auto none = of(Type::Point, kLine);
  EXPECT_EQ(none.terms, Terms{std::string{StoredCells::kNoShapeTerm}});
  EXPECT_TRUE(none.store.empty());
  EXPECT_EQ(
    of(Type::Shape, R"({"type":"GeometryCollection","geometries":[]})").terms,
    Terms{std::string{StoredCells::kNothingTerm}});
}

TEST(GeoTokenizerTest, ValuesWithoutAShapeAreMarkedOrRejected) {
  const auto geojson = GeoJson();
  const auto fields = GeoPointTokenizer::Make(
    {.latitude = {"lat", "x"}, .longitude = {"lng"}}, tests::MakeCtx());
  const auto pairs = GeoPointTokenizer::Make({}, tests::MakeCtx());
  const std::vector<std::string> values{std::begin(kNoShapes),
                                        std::end(kNoShapes)};
  const Terms marked{std::string{StoredCells::kNoShapeTerm}};
  for (auto* tokenizer : {geojson.get(), fields.get(), pairs.get()}) {
    for (const auto& terms : FillColumn(*tokenizer, values)) {
      EXPECT_EQ(terms, marked);
    }
    RejectedDocs rejected;
    for (const auto& terms : FillColumn(*tokenizer, values, &rejected)) {
      EXPECT_TRUE(terms.empty());
    }
    EXPECT_EQ(rejected.docs.size(), values.size());
  }
}

TEST(GeoTokenizerTest, ColumnsFillAsTheirValues) {
  const std::vector<std::string> shapes{
    Blob("POINT(1 2)"), Blob("POLYGON((0 0, 2 0, 2 2, 0 0))"),
    Blob("POINT EMPTY"), Blob("LINESTRING(5 5, 6 7)"), Blob("POINT(-9 80)")};
  std::vector<std::string> texts{
    R"({"type":"Point","coordinates":[1,2]})", "{}",
    R"({"type":"LineString","coordinates":[[1,2],[3,4]]})", "[3,4]"};
  const auto expect = [](Tokenizer& tokenizer,
                         const std::vector<std::string>& values) {
    const auto rows = FillColumn(tokenizer, values);
    for (size_t row = 0; row != values.size(); ++row) {
      EXPECT_EQ(rows[row], Analyze(tokenizer, values[row]).terms) << row;
    }
  };
  expect(*GeoJson(), texts);
  expect(*GeoJson({}, LogicalTypeId::GEOMETRY), shapes);
  expect(*GeoJson({}, LogicalTypeId::GEOGRAPHY), shapes);
}

TEST(GeoTokenizerTest, CountsItsMemory) {
  const auto tokenizer = GeoJson();
  const auto before = tokenizer->MemoryUsage();
  Analyze(*tokenizer,
          R"({"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,0]]]})");
  EXPECT_GT(tokenizer->MemoryUsage(), before);
}

TEST(GeoTermsTest, ATermIsAMarkerAndABigEndianCell) {
  const S2CellId cell{S2LatLng::FromDegrees(1.0, 2.0).ToPoint()};
  const auto plain = irs::geo_terms::Term({}, cell, false, '$');
  const auto covering = irs::geo_terms::Term({}, cell, true, '$');
  ASSERT_EQ(8, plain.size());
  ASSERT_EQ(9, covering.size());
  EXPECT_EQ('$', covering.front());
  EXPECT_EQ(plain, covering.substr(1));
  uint64_t big_endian = 0;
  std::memcpy(&big_endian, plain.data(), sizeof big_endian);
  EXPECT_EQ(cell.id(), std::byteswap(big_endian));
  EXPECT_EQ("ab#" + plain, irs::geo_terms::Term("ab", cell, true, '#'));
}

TEST(GeoTermsTest, QueriesTakeTheTermsOfS2) {
  const std::vector<S2Point> ring{S2LatLng::FromDegrees(0, 0).ToPoint(),
                                  S2LatLng::FromDegrees(0, 2).ToPoint(),
                                  S2LatLng::FromDegrees(2, 2).ToPoint(),
                                  S2LatLng::FromDegrees(2, 0).ToPoint()};
  const S2Polygon polygon{std::make_unique<S2Loop>(ring)};
  const auto point = S2LatLng::FromDegrees(1.0, 2.0).ToPoint();
  for (const auto& variant : kVariants) {
    for (const bool points_only : {false, true}) {
      const auto options = variant.Cells(points_only);
      S2RegionTermIndexer oracle{options};
      EXPECT_EQ(InBytes(oracle.GetQueryTerms(point, {})),
                irs::geo_terms::QueryTerms(options, point, {}));
      EXPECT_EQ(InBytes(oracle.GetQueryTerms(polygon, {})),
                irs::geo_terms::QueryTerms(options, polygon, {}));
      EXPECT_EQ(InBytes(oracle.GetQueryTerms(point, "p:"), "p:"),
                irs::geo_terms::QueryTerms(options, point, "p:"));
    }
  }
}
