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

#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/utils/geo/shape_container.hpp>
#include <iresearch/utils/geo/wkb.hpp>
#include <string>
#include <string_view>

namespace {

void ParseWkb(benchmark::State& state, std::string_view wkt) {
  duckdb::StringHeap heap;
  duckdb::string_t wkb;
  std::string error;
  if (!duckdb::Geometry::TryFromString(wkt, wkb, heap, error)) {
    state.SkipWithError(error);
    return;
  }
  const auto parse =
    state.range(0) ? irs::geo::ParseShapeWKBFromIndex : irs::geo::ParseShapeWKB;
  for (auto _ : state) {
    irs::geo::ShapeContainer shape;
    if (!parse(wkb.AsView(), shape)) {
      state.SkipWithError("invalid WKB");
      break;
    }
    benchmark::DoNotOptimize(shape);
  }
}

BENCHMARK_CAPTURE(ParseWkb, polygon,
                  "POLYGON((0 0,0.02 0,0.02 0.02,0 0.02,0 0))")
  ->ArgName("from_index")
  ->Arg(0)
  ->Arg(1);
BENCHMARK_CAPTURE(ParseWkb, hole,
                  "POLYGON((0 0,0.02 0,0.02 0.02,0 0.02,0 0),"
                  "(0.01 0.01,0.01 0.015,0.015 0.015,0.015 0.01,0.01 0.01))")
  ->ArgName("from_index")
  ->Arg(0)
  ->Arg(1);
BENCHMARK_CAPTURE(ParseWkb, multipolygon,
                  "MULTIPOLYGON(((0 0,0.02 0,0.02 0.02,0 0.02,0 0)),"
                  "((0.03 0,0.05 0,0.05 0.02,0.03 0.02,0.03 0)))")
  ->ArgName("from_index")
  ->Arg(0)
  ->Arg(1);
BENCHMARK_CAPTURE(ParseWkb, overlapping_bounds,
                  "MULTIPOLYGON(((0 0,4 0,0 4,0 0)),((4 4,1 4,4 1,4 4)))")
  ->ArgName("from_index")
  ->Arg(0)
  ->Arg(1);

}  // namespace
