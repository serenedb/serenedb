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
#include <absl/cleanup/cleanup.h>
#include <cuda_runtime_api.h>

#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/build_backend_cuda.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/knn.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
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

void ExpectNearTies(std::span<const float> rows,
                    std::span<const float> centroids, uint32_t d,
                    const std::vector<uint32_t>& want,
                    const std::vector<uint32_t>& got) {
  ASSERT_EQ(want.size(), got.size());
  for (size_t i = 0; i < want.size(); ++i) {
    if (want[i] == got[i]) {
      continue;
    }
    const float* row = rows.data() + i * d;
    const float best = Dot(row, centroids.data() + size_t{want[i]} * d, d);
    const float other = Dot(row, centroids.data() + size_t{got[i]} * d, d);
    EXPECT_NEAR(best, other, 1e-4f * (1.f + std::fabs(best))) << "row " << i;
  }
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

template<typename T>
auto PageLock(std::vector<T>& values) {
  EXPECT_EQ(cudaHostRegister(values.data(), values.size() * sizeof(T),
                             cudaHostRegisterDefault),
            cudaSuccess);
  return absl::MakeCleanup(
    [data = values.data()] { cudaHostUnregister(data); });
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

TEST_F(ivf_cuda_build_backend_test, assigns_across_tiles_like_the_cpu) {
  constexpr uint32_t d = 8;
  constexpr size_t n = 9001;
  constexpr size_t k = 8195;
  const auto rows = MakeRows(d, n, 6);
  const auto centroids = MakeRows(d, k, 7);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  std::vector<uint32_t> want;
  std::vector<uint32_t> got;
  cpu.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                           want);
  cuda.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                            got);
  ExpectNearTies(rows, centroids, d, want, got);
}

TEST_F(ivf_cuda_build_backend_test, ties_pick_the_lowest_centroid) {
  constexpr uint32_t d = 8;
  constexpr size_t n = 2000;
  constexpr size_t k = 4100;
  std::mt19937 rng{8};
  std::uniform_int_distribution<int> small{-2, 2};
  auto make = [&](size_t count) {
    std::vector<float> values(count * d);
    for (float& v : values) {
      v = static_cast<float>(small(rng));
    }
    return values;
  };
  auto centroids = make(k);
  const auto rows = make(n);
  constexpr std::array<std::array<size_t, 2>, 3> kTwins{{
    {10, 11},
    {4095, 4096},
    {7, 4099},
  }};
  for (const auto [low, high] : kTwins) {
    std::copy_n(centroids.data() + low * d, d, centroids.data() + high * d);
  }
  std::vector<uint32_t> lowest(n);
  for (size_t i = 0; i < n; ++i) {
    float best = -std::numeric_limits<float>::infinity();
    for (size_t c = 0; c < k; ++c) {
      const float score = Dot(rows.data() + i * d, centroids.data() + c * d, d);
      if (score > best) {
        best = score;
        lowest[i] = static_cast<uint32_t>(c);
      }
    }
  }
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  std::vector<uint32_t> want;
  std::vector<uint32_t> got;
  cpu.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                           want);
  cuda.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                            got);
  EXPECT_EQ(want, lowest);
  EXPECT_EQ(got, lowest);
}

TEST_F(ivf_cuda_build_backend_test, recovers_from_a_failed_allocation) {
  constexpr size_t kFloats = 1000;
  constexpr size_t kTooManyFloats = size_t{1} << 43;
  cuda::GrowingBuffer<float> buffer;
  ASSERT_TRUE(buffer.Reserve(kFloats, "allocating vectors"));
  try {
    buffer.Reserve(kTooManyFloats, "allocating vectors");
    FAIL() << "the allocation succeeded";
  } catch (const IvfBackendException& e) {
    EXPECT_TRUE(std::string_view{e.what()}.starts_with("allocating vectors: "))
      << e.what();
  }
  EXPECT_TRUE(buffer.Reserve(kFloats, "allocating vectors"));
}

TEST_F(ivf_cuda_build_backend_test, finishes_copies_before_an_error) {
  if (!duckdb::FaultPoints::Arm("irs::cuda::FlatSearch::Assign") ||
      !duckdb::FaultPoints::Arm("irs::cuda::FlatSearch::AssignRows")) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  constexpr uint32_t d = 1024;
  constexpr size_t n = 8192;
  constexpr float kNoScore = std::numeric_limits<float>::infinity();
  constexpr uint32_t kNoCentroid = std::numeric_limits<uint32_t>::max();
  const auto rows = MakeRows(d, n, 13);
  cuda::FlatSearch search{d};
  search.Load(rows.data(), n);
  {
    std::vector<float> dis(n, kNoScore);
    std::vector<int64_t> ids(n);
    const auto lock = PageLock(dis);
    EXPECT_THROW(search.Assign(rows.data(), n, dis.data(), ids.data()),
                 IvfBackendException);
    EXPECT_EQ(absl::c_count(dis, kNoScore), 0);
  }
  {
    std::vector<uint32_t> out(n, kNoCentroid);
    const auto lock = PageLock(out);
    EXPECT_THROW(search.AssignRows(n, rows.data(), n, rows.data(), out),
                 IvfBackendException);
    EXPECT_EQ(absl::c_count(out, kNoCentroid), 0);
  }
}

TEST_F(ivf_cuda_build_backend_test, kmeans_assignment_matches_nearest_ip) {
  constexpr uint32_t d = 32;
  constexpr size_t n = 6000;
  constexpr size_t k = 300;
  const auto rows = MakeRows(d, n, 9);
  const auto centroids = MakeRows(d, k, 10);
  std::vector<float> want_dis(n);
  std::vector<int64_t> want_ids(n);
  NearestIP(rows.data(), n, centroids.data(), k, d, want_dis.data(),
            want_ids.data());
  cuda::FlatSearch search{d};
  search.Load(rows.data(), n);
  std::vector<float> dis(n);
  std::vector<int64_t> ids(n);
  for (int round = 0; round < 2; ++round) {
    search.Assign(centroids.data(), k, dis.data(), ids.data());
    for (size_t i = 0; i < n; ++i) {
      ASSERT_NEAR(want_dis[i], dis[i], 1e-4f * (1.f + std::fabs(want_dis[i])))
        << "row " << i;
      if (want_ids[i] != ids[i]) {
        const float other =
          Dot(rows.data() + i * d, centroids.data() + ids[i] * d, d);
        EXPECT_NEAR(want_dis[i], other, 1e-4f * (1.f + std::fabs(want_dis[i])))
          << "row " << i;
      }
    }
  }
  search.Unload();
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
