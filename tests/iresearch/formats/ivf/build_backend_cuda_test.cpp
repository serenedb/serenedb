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

#include <array>
#include <cmath>
#include <cstring>
#include <random>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/build_backend_cuda.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "tests/iresearch/tests_shared.hpp"

using namespace irs;

namespace {

std::vector<float> MakeRows(uint32_t d, size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> rows(n * d);
  for (float& v : rows) {
    v = nd(rng);
  }
  return rows;
}

float Dot(const float* a, const float* b, uint32_t d) {
  float sum = 0.f;
  for (uint32_t i = 0; i < d; ++i) {
    sum += a[i] * b[i];
  }
  return sum;
}

std::vector<float> Payload(duckdb::MemoryStream& file) {
  std::vector<float> floats(file.GetPosition() / sizeof(float));
  std::memcpy(floats.data(), file.GetData(), floats.size() * sizeof(float));
  return floats;
}

std::vector<float> EncodeChunks(IvfBuildBackend& backend,
                                QuantizerWriter& writer,
                                std::span<const float> rows, uint32_t d) {
  constexpr std::array<size_t, 5> kChunks{7, 2048, 1, 900, 44};
  duckdb::MemoryStream file;
  size_t off = 0;
  for (const size_t m : kChunks) {
    backend.EncodePayload(writer, file, rows.data() + off * d, m);
    off += m;
  }
  writer.Finish(file);
  return Payload(file);
}

class ivf_cuda_build_backend_test : public ::testing::Test {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

}  // namespace

TEST_F(ivf_cuda_build_backend_test, assigns_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 5000;
  constexpr size_t k = 100;
  const auto rows = MakeRows(d, n, 1);
  const auto centroids = MakeRows(d, k, 2);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  std::vector<uint32_t> want;
  std::vector<uint32_t> got;
  for (int round = 0; round < 2; ++round) {
    cpu.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                             want);
    cuda.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                              got);
    ASSERT_EQ(want.size(), n);
    ASSERT_EQ(got.size(), n);
    for (size_t i = 0; i < n; ++i) {
      if (want[i] == got[i]) {
        continue;
      }
      const float* row = rows.data() + i * d;
      const float best = Dot(row, centroids.data() + size_t{want[i]} * d, d);
      const float other = Dot(row, centroids.data() + size_t{got[i]} * d, d);
      EXPECT_NEAR(best, other, 1e-4f * (1.f + std::fabs(best))) << "row " << i;
    }
  }

  cuda.FindNearestCentroids(VectorMetric::InnerProduct,
                            std::span{centroids}.first(d), d, rows, got);
  EXPECT_EQ(got, std::vector<uint32_t>(n, 0));
}

TEST_F(ivf_cuda_build_backend_test, trains_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 4000;
  constexpr uint32_t k = 32;
  const auto rows = MakeRows(d, n, 3);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  const auto want = TrainCentroids(cpu, VectorMetric::InnerProduct, rows.data(),
                                   n, k, d, /*seed=*/11, /*niter=*/10,
                                   /*nredo=*/1, ClusteringAlgo::Lloyd);
  const auto got = TrainCentroids(cuda, VectorMetric::InnerProduct, rows.data(),
                                  n, k, d, /*seed=*/11, /*niter=*/10,
                                  /*nredo=*/1, ClusteringAlgo::Lloyd);
  ASSERT_EQ(want.size(), size_t{k} * d);
  ASSERT_EQ(got.size(), want.size());
  for (size_t i = 0; i < want.size(); ++i) {
    EXPECT_NEAR(want[i], got[i], 1e-4f) << "value " << i;
  }
}

TEST_F(ivf_cuda_build_backend_test, encodes_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 4);
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto cpu_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  auto cuda_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  cpu_writer->Train(rows.data(), n);
  cuda_writer->Train(rows.data(), n);
  ASSERT_NE(cuda_writer->Rotation(), nullptr);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  const auto want = EncodeChunks(cpu, *cpu_writer, rows, d);
  const auto got = EncodeChunks(cuda, *cuda_writer, rows, d);
  ASSERT_EQ(want.size(), got.size());
  for (size_t i = 0; i < want.size(); ++i) {
    ASSERT_NEAR(want[i], got[i], 1e-5f * (1.f + std::fabs(want[i])))
      << "float " << i;
  }
}

TEST_F(ivf_cuda_build_backend_test, encodes_unrotated_rows_unchanged) {
  constexpr uint32_t d = 32;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 5);
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto cpu_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  auto cuda_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  cpu_writer->Train(rows.data(), n);
  cuda_writer->Train(rows.data(), n);
  ASSERT_EQ(cuda_writer->Rotation(), nullptr);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  EXPECT_EQ(EncodeChunks(cpu, *cpu_writer, rows, d),
            EncodeChunks(cuda, *cuda_writer, rows, d));
}
