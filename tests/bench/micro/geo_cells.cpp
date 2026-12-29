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
#include <string>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"

namespace {

using irs::geo::CellSearch;
using irs::geo::Extent;
using irs::geo::GeometryRow;
using irs::geo::StoredCells;

constexpr std::string_view kPoint = "POINT(13.4 52.5)";
constexpr std::string_view kLine =
  "LINESTRING(13.4 52.5,13.41 52.51,13.43 52.5,13.44 52.52)";
constexpr std::string_view kPolygon =
  "POLYGON((13.4 52.5,13.42 52.5,13.42 52.52,13.4 52.52,13.4 52.5))";
constexpr std::string_view kParts =
  "MULTIPOLYGON(((13.4 52.5,13.42 52.5,13.42 52.52,13.4 52.5)),"
  "((13.5 52.5,13.52 52.5,13.52 52.52,13.5 52.5)))";

class Shape {
 public:
  explicit Shape(std::string_view wkt) {
    std::string error;
    duckdb::Geometry::TryFromString(duckdb::string_t::Unsafe(wkt), _blob, _heap,
                                    error);
  }

  GeometryRow Row() const { return GeometryRow{_blob}; }

 private:
  duckdb::StringHeap _heap;
  duckdb::string_t _blob;
};

void Stored(benchmark::State& state, StoredCells::Space space,
            std::string_view wkt) {
  const Shape shape{wkt};
  StoredCells cells{irs::geo::GeoOptions{}.Cells(/*points_only=*/false), space};
  uint64_t bytes = 0;
  for (auto _ : state) {
    cells.ForEachTerm(cells.Read(shape.Row()),
                      [&](std::string_view term) { bytes += term.size(); });
  }
  benchmark::DoNotOptimize(bytes);
}

struct Posting {
  uint32_t docs_count = 1000;
};

void Wanted(benchmark::State& state, StoredCells::Space space,
            std::string_view wkt) {
  const Shape shape{wkt};
  const auto options = irs::geo::GeoOptions{}.Cells(/*points_only=*/false);
  const irs::geo::Globe globe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};
  const auto reach = globe.ReachOf(1000, /*use_spheroid=*/true);
  const Posting everywhere;
  uint64_t taken = 0;
  for (auto _ : state) {
    const auto search =
      space == StoredCells::Space::Plane
        ? CellSearch::OnPlane(options, shape.Row(), Extent::Shape, 0.01)
        : CellSearch::OnGlobe(options, shape.Row(), Extent::Shape, reach);
    search->Walk<Posting>(
      /*points_only=*/false,
      [&](std::string_view term) {
        return term.size() == 8 ? &everywhere : nullptr;
      },
      [&](const Posting& posting) { taken += posting.docs_count; });
  }
  benchmark::DoNotOptimize(taken);
}

BENCHMARK_CAPTURE(Stored, plane_point, StoredCells::Space::Plane, kPoint);
BENCHMARK_CAPTURE(Stored, plane_line, StoredCells::Space::Plane, kLine);
BENCHMARK_CAPTURE(Stored, plane_polygon, StoredCells::Space::Plane, kPolygon);
BENCHMARK_CAPTURE(Stored, plane_parts, StoredCells::Space::Plane, kParts);
BENCHMARK_CAPTURE(Stored, globe_point, StoredCells::Space::Globe, kPoint);
BENCHMARK_CAPTURE(Stored, globe_line, StoredCells::Space::Globe, kLine);
BENCHMARK_CAPTURE(Stored, globe_polygon, StoredCells::Space::Globe, kPolygon);
BENCHMARK_CAPTURE(Stored, globe_parts, StoredCells::Space::Globe, kParts);
BENCHMARK_CAPTURE(Wanted, plane_point, StoredCells::Space::Plane, kPoint);
BENCHMARK_CAPTURE(Wanted, plane_polygon, StoredCells::Space::Plane, kPolygon);
BENCHMARK_CAPTURE(Wanted, globe_point, StoredCells::Space::Globe, kPoint);
BENCHMARK_CAPTURE(Wanted, globe_polygon, StoredCells::Space::Globe, kPolygon);

}  // namespace
