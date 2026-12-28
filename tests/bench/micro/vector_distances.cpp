////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <cstddef>
#include <memory>
#include <vector>

#include "iresearch/utils/distance/array_kernels.hpp"

// Vector construction is done in the fixture's SetUp, outside the timed loop.
// Parameterized by dimension: 64, 128, 256, 512, 1024, 2048.

#define DISTANCES_BENCHMARK_REGISTER(BaseClass, Method) \
  BENCHMARK_REGISTER_F(BaseClass, Method)               \
    ->Arg(64)                                           \
    ->Arg(128)                                          \
    ->Arg(256)                                          \
    ->Arg(512)                                          \
    ->Arg(1024)                                         \
    ->Arg(2048)

namespace {

std::vector<float> MakeFloatData(int dim, float start, float step = 0.01f) {
  std::vector<float> v(dim);
  for (int i = 0; i < dim; ++i) {
    v[i] = start + static_cast<float>(i) * step;
  }
  return v;
}

class DistanceFixture : public benchmark::Fixture {
 public:
  void SetUp(benchmark::State& state) override {
    const int dim = state.range(0);
    ldata = MakeFloatData(dim, 1.0f);
    rdata = MakeFloatData(dim, 2.0f);
  }

  std::vector<float> ldata;
  std::vector<float> rdata;
};

[[gnu::noinline]] float SdbComputeL2(const float* left, const float* right,
                                     size_t sz) {
  return duckdb::DistanceSquaredOp::Operation(left, right, sz);
}

[[gnu::noinline]] float SdbComputeL1(const float* left, const float* right,
                                     size_t sz) {
  return duckdb::L1DistanceOp::Operation(left, right, sz);
}

[[gnu::noinline]] float SdbComputeDotProduct(const float* left,
                                             const float* right, size_t sz) {
  return duckdb::InnerProductOp::Operation(left, right, sz);
}

[[gnu::noinline]] float SdbComputeCosine(const float* left, const float* right,
                                         size_t sz) {
  return duckdb::CosineSimilarityOp::Operation(left, right, sz);
}

BENCHMARK_DEFINE_F(DistanceFixture, SdbL2Squared)(benchmark::State& state) {
  for (auto _ : state) {
    float result = SdbComputeL2(ldata.data(), rdata.data(), ldata.size());
    benchmark::DoNotOptimize(result);
  }
}

DISTANCES_BENCHMARK_REGISTER(DistanceFixture, SdbL2Squared);

BENCHMARK_DEFINE_F(DistanceFixture, SdbL1Distance)(benchmark::State& state) {
  for (auto _ : state) {
    float result = SdbComputeL1(ldata.data(), rdata.data(), ldata.size());
    benchmark::DoNotOptimize(result);
  }
}

DISTANCES_BENCHMARK_REGISTER(DistanceFixture, SdbL1Distance);

BENCHMARK_DEFINE_F(DistanceFixture, SdbDotProduct)(benchmark::State& state) {
  for (auto _ : state) {
    float result =
      SdbComputeDotProduct(ldata.data(), rdata.data(), ldata.size());
    benchmark::DoNotOptimize(result);
  }
}

DISTANCES_BENCHMARK_REGISTER(DistanceFixture, SdbDotProduct);

BENCHMARK_DEFINE_F(DistanceFixture, SdbCosine)(benchmark::State& state) {
  for (auto _ : state) {
    float result = SdbComputeCosine(ldata.data(), rdata.data(), ldata.size());
    benchmark::DoNotOptimize(result);
  }
}
DISTANCES_BENCHMARK_REGISTER(DistanceFixture, SdbCosine);

}  // namespace
