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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <iresearch/formats/ivf/build_backend_cpu.hpp>
#include <iresearch/formats/ivf/build_backend_cuda.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/formats/ivf/quantizer.hpp>
#include <numeric>
#include <random>
#include <span>
#include <vector>

#include "tests_shared.hpp"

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

std::vector<uint32_t> Shuffled(size_t n, uint32_t seed) {
  std::vector<uint32_t> ids(n);
  std::iota(ids.begin(), ids.end(), 0);
  std::shuffle(ids.begin(), ids.end(), std::mt19937{seed});
  return ids;
}

std::vector<float> Gathered(std::span<const float> rows,
                            std::span<const uint32_t> ids, uint32_t d) {
  std::vector<float> out(ids.size() * d);
  for (size_t i = 0; i < ids.size(); ++i) {
    std::memcpy(out.data() + i * d, rows.data() + size_t{ids[i]} * d,
                d * sizeof(float));
  }
  return out;
}

std::unique_ptr<IvfVectorCache> Cache(CudaIvfBuildBackend& cuda,
                                      std::span<const float> rows, uint32_t d) {
  const size_t n = rows.size() / d;
  auto cache = cuda.MakeVectorCache(n);
  if (cache) {
    const size_t half = n / 2;
    cache->Append(rows.data(), half);
    cache->Append(rows.data() + half * d, n - half);
  }
  return cache;
}

std::vector<float> EncodeCached(IvfVectorCache& cache, QuantizerWriter& writer,
                                std::span<const uint32_t> ids) {
  constexpr std::array<size_t, 5> kChunks{7, 2500, 1, 448, 44};
  duckdb::MemoryStream file;
  size_t off = 0;
  for (const size_t m : kChunks) {
    cache.EncodePayload(writer, file, ids.subspan(off, m));
    off += m;
  }
  cache.FinishPayload(writer, file);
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

TEST_F(ivf_cuda_build_backend_test, cached_vectors_encode_in_the_given_order) {
  constexpr uint32_t d = 32;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 6);
  const auto ids = Shuffled(n, 7);
  auto writer = MakeQuantizerWriter({.kind = VectorQuantization::None}, d,
                                    VectorMetric::InnerProduct);
  writer->Train(rows.data(), n);
  ASSERT_EQ(writer->Rotation(), nullptr);
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  EXPECT_EQ(EncodeCached(*cache, *writer, ids), Gathered(rows, ids, d));
}

TEST_F(ivf_cuda_build_backend_test, cached_vectors_encode_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 8);
  const auto ids = Shuffled(n, 9);
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto cpu_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  auto cuda_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  cpu_writer->Train(rows.data(), n);
  cuda_writer->Train(rows.data(), n);
  ASSERT_NE(cuda_writer->Rotation(), nullptr);
  CpuIvfBuildBackend cpu;
  const auto want = EncodeChunks(cpu, *cpu_writer, Gathered(rows, ids, d), d);
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  const auto got = EncodeCached(*cache, *cuda_writer, ids);
  ASSERT_EQ(want.size(), got.size());
  for (size_t i = 0; i < want.size(); ++i) {
    ASSERT_NEAR(want[i], got[i], 1e-5f * (1.f + std::fabs(want[i])))
      << "float " << i;
  }
}
