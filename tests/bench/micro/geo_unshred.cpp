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

#include <benchmark/benchmark.h>

#include <cstdint>
#include <random>
#include <string>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace {

enum Shapes : int64_t {
  Points,
  Lines,
  Polygons,
  PointsAndLines,
  LinesAndPolygons,
  ManyCorners,
};

std::string Corners(std::mt19937_64& random, int64_t count, bool closed) {
  std::uniform_real_distribution<double> ordinate{-180, 180};
  std::string text;
  std::string first;
  for (int64_t at = 0; at != count; ++at) {
    const auto corner = closed && at + 1 == count
                          ? first
                          : std::to_string(ordinate(random)) + " " +
                              std::to_string(ordinate(random));
    if (at == 0) {
      first = corner;
    } else {
      text += ", ";
    }
    text += corner;
  }
  return text;
}

std::string Shape(std::mt19937_64& random, Shapes shapes) {
  const auto point = [&] { return "POINT(" + Corners(random, 1, false) + ")"; };
  const auto line = [&] {
    const auto corners = 2 + static_cast<int64_t>(random() % 5);
    return "LINESTRING(" + Corners(random, corners, false) + ")";
  };
  const auto polygon = [&](int64_t corners) {
    return "POLYGON((" + Corners(random, corners, true) + "))";
  };
  switch (shapes) {
    case Points:
      return point();
    case Lines:
      return line();
    case Polygons:
      return polygon(4 + static_cast<int64_t>(random() % 5));
    case PointsAndLines:
      return random() % 2 == 0 ? point() : line();
    case LinesAndPolygons:
      return random() % 2 == 0 ? line() : polygon(5);
    case ManyCorners:
      return polygon(200);
  }
}

void BmGeoUnshred(benchmark::State& state) {
  constexpr duckdb::idx_t kRows = STANDARD_VECTOR_SIZE;
  std::mt19937_64 random{7};
  duckdb::Vector blobs{duckdb::LogicalType::GEOMETRY(), kRows};
  auto& heap = duckdb::StringVector::GetStringHeap(blobs);
  auto* const values =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(blobs);
  size_t bytes = 0;
  for (duckdb::idx_t row = 0; row != kRows; ++row) {
    const auto text = Shape(random, static_cast<Shapes>(state.range(0)));
    duckdb::ShapeError error;
    const auto parsed =
      duckdb::Geometry::FromText(duckdb::string_t{text}, heap, error);
    if (!parsed) {
      state.SkipWithError(error.message);
      return;
    }
    values[row] = parsed->shape;
    bytes += values[row].GetSize();
  }
  duckdb::FlatVector::SetSize(blobs, kRows);
  irs::geo::ShapeCensus census;
  census.Add(blobs, kRows);
  const auto shredded = irs::geo::Shred(blobs, kRows, census.Layout());
  for (auto _ : state) {
    duckdb::Vector out{duckdb::LogicalType::GEOMETRY(), kRows};
    irs::geo::Unshred(shredded, kRows, out, 0);
    benchmark::DoNotOptimize(
      duckdb::FlatVector::GetData<duckdb::string_t>(out));
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(kRows));
  state.SetBytesProcessed(state.iterations() * static_cast<int64_t>(bytes));
}

BENCHMARK(BmGeoUnshred)->ArgName("shapes")->DenseRange(Points, ManyCorners);

}  // namespace
