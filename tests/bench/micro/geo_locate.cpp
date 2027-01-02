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

#include <cmath>
#include <cstdint>
#include <numbers>
#include <random>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace {

using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::PointInArea;
using irs::geo::Vertices;

constexpr double kRadius = 8;

std::vector<double> Ring(const Point& center, int64_t corners) {
  std::vector<double> ring;
  for (int64_t at = 0; at <= corners; ++at) {
    const auto angle = 2 * std::numbers::pi *
                       static_cast<double>(at % corners) /
                       static_cast<double>(corners);
    ring.push_back(center.x + kRadius * std::cos(angle));
    ring.push_back(center.y + kRadius * std::sin(angle));
  }
  return ring;
}

template<typename Sink>
void Feed(Sink& sink, const std::vector<double>& ring) {
  const auto* const bytes =
    reinterpret_cast<duckdb::const_data_ptr_t>(ring.data());
  sink.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
  sink.Part(Vertices{
    {bytes, bytes + sizeof(double)}, 2 * sizeof(double), ring.size() / 2});
  sink.End();
}

void Prepare(benchmark::State& state) {
  const auto ring = Ring({0, 0}, state.range(0));
  for (auto _ : state) {
    PlaneShape shape;
    Feed(shape, ring);
    shape.PrepareToShare();
    benchmark::DoNotOptimize(shape);
  }
}

void Directly(benchmark::State& state) {
  const auto ring = Ring({0, 0}, state.range(0));
  Point point{0, 0.1};
  for (auto _ : state) {
    point.x += 1e-9;
    PointInArea area{point, /*all_finite=*/true};
    Feed(area, ring);
    benchmark::DoNotOptimize(area.Found());
  }
}

struct ManyAreas {
  static constexpr size_t kAreas = 200;
  static constexpr size_t kPoints = 1 << 20;
  static constexpr size_t kMostAhead = 64;

  ManyAreas() {
    std::mt19937_64 random{7};
    std::uniform_real_distribution<double> offset{-kRadius, kRadius};
    std::vector<Point> centers;
    for (size_t at = 0; at != kAreas; ++at) {
      centers.push_back({static_cast<double>(at % 20) * 18 - 170,
                         static_cast<double>(at / 20) * 15 - 70});
      Feed(areas[at], Ring(centers[at], 2000));
      areas[at].PrepareToShare();
    }
    for (size_t at = 0; at != kPoints + kMostAhead; ++at) {
      area_of.push_back(random() % kAreas);
      const auto& center = centers[area_of.back()];
      points.push_back({center.x + offset(random), center.y + offset(random)});
    }
  }

  std::vector<PlaneShape> areas{kAreas};
  std::vector<size_t> area_of;
  std::vector<Point> points;
};

void Locate(benchmark::State& state) {
  static const ManyAreas data;
  const auto ahead = static_cast<size_t>(state.range(0));
  size_t inside = 0;
  for (auto _ : state) {
    for (size_t at = 0; at != ManyAreas::kPoints; ++at) {
      if (ahead != 0) {
        data.areas[data.area_of[at + ahead]].PreparedStripes()->Prefetch(
          data.points[at + ahead]);
      }
      inside += data.areas[data.area_of[at]].Locate(data.points[at]) ==
                irs::geo::Location::Interior;
    }
  }
  benchmark::DoNotOptimize(inside);
  state.SetItemsProcessed(state.iterations() * ManyAreas::kPoints);
}

BENCHMARK(Prepare)->Arg(33)->Arg(100)->Arg(1000)->Arg(10000);
BENCHMARK(Directly)->Arg(4)->Arg(33)->Arg(100)->Arg(1000)->Arg(10000);
BENCHMARK(Locate)->Arg(0)->Arg(4)->Arg(12)->Arg(24);

}  // namespace
