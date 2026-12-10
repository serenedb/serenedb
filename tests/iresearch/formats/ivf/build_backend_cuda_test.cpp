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
#include <cuda_runtime_api.h>
#include <faiss/impl/fast_scan/fast_scan.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <iresearch/formats/ivf/build_backend_cpu.hpp>
#include <iresearch/formats/ivf/build_backend_cuda.hpp>
#include <iresearch/formats/ivf/centroids.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/formats/ivf/quantizer.hpp>
#include <iresearch/formats/ivf/quantizers/common.hpp>
#include <iresearch/index/vector_distance.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <numeric>
#include <random>
#include <span>
#include <tuple>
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

std::vector<uint8_t> Bytes(duckdb::MemoryStream& file) {
  return {file.GetData(), file.GetData() + file.GetPosition()};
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

cudaMemoryType MemoryType(const void* data) {
  cudaPointerAttributes attributes{};
  EXPECT_EQ(cudaPointerGetAttributes(&attributes, data), cudaSuccess);
  return attributes.type;
}

std::vector<float> MakeMetricRows(VectorMetric metric, uint32_t d, size_t n,
                                  uint32_t seed) {
  auto rows = MakeRows(d, n, seed);
  if (metric == VectorMetric::Cosine) {
    NormalizeRows(rows.data(), n, d);
  }
  return rows;
}

constexpr std::array<size_t, 5> kClusters{7, 2500, 1, 448, 44};
constexpr size_t kClusterRows = 3000;

struct Payloads {
  std::vector<uint8_t> want;
  std::vector<uint8_t> got;
};

Payloads EncodeClusters(QuantizerWriter& cpu_writer,
                        QuantizerWriter& cuda_writer, IvfVectorCache& cache,
                        std::span<const float> rows, uint32_t d,
                        uint32_t seed) {
  const auto ids = Shuffled(kClusterRows, seed);
  const auto centroids = MakeRows(d, kClusters.size(), seed + 1);
  duckdb::MemoryStream want;
  duckdb::MemoryStream got;
  size_t off = 0;
  for (size_t c = 0; c < kClusters.size(); ++c) {
    const auto cluster = std::span{ids}.subspan(off, kClusters[c]);
    off += cluster.size();
    cpu_writer.SetClusterCentroid(centroids.data() + c * d);
    cuda_writer.SetClusterCentroid(centroids.data() + c * d);
    const auto gathered = Gathered(rows, cluster, d);
    cpu_writer.Encode(want, gathered.data(), cluster.size());
    cache.EncodePayload(cuda_writer, got, cluster);
  }
  cpu_writer.Finish(want);
  cache.FinishPayload(cuda_writer, got);
  return {.want = Bytes(want), .got = Bytes(got)};
}

void ExpectNearest(VectorMetric metric, std::span<const float> rows,
                   std::span<const float> centroids, uint32_t d,
                   std::span<const uint32_t> want,
                   std::span<const uint32_t> got) {
  ASSERT_EQ(want.size(), rows.size() / d);
  ASSERT_EQ(got.size(), want.size());
  for (size_t i = 0; i < want.size(); ++i) {
    if (want[i] == got[i]) {
      continue;
    }
    const float* row = rows.data() + i * d;
    const auto score = [&](uint32_t c) {
      return Resolve(metric, [&]<VectorMetric Metric>() {
        return ComputeDistance<Metric>(row, centroids.data() + size_t{c} * d,
                                       d);
      });
    };
    const float best = score(want[i]);
    EXPECT_NEAR(best, score(got[i]), 1e-4f * (1.f + std::fabs(best)))
      << "row " << i;
  }
}

class TrainedK final : public IvfBuildBackend {
 public:
  explicit TrainedK(IvfBuildBackend& backend) : _backend{backend} {}

  const std::vector<size_t>& Ks() const noexcept { return _ks; }

  ClusteringAlgo Clustering() const final { return _backend.Clustering(); }

  void TrainKMeans(faiss::Clustering& clustering, size_t n,
                   const float* rows) final {
    _ks.push_back(clustering.k);
    _backend.TrainKMeans(clustering, n, rows);
  }

  void FindNearestCentroids(VectorMetric metric,
                            std::span<const float> centroids, size_t d,
                            std::span<const float> rows,
                            std::vector<uint32_t>& out) final {
    _backend.FindNearestCentroids(metric, centroids, d, rows, out);
  }

  void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                     const float* rows, size_t n) final {
    _backend.EncodePayload(qw, out, rows, n);
  }

  std::unique_ptr<IvfVectorCache> MakeVectorCache(size_t rows) final {
    return _backend.MakeVectorCache(rows);
  }

  void RegisterTransferBuffer(std::span<float> buffer) final {
    _backend.RegisterTransferBuffer(buffer);
  }

  void UnregisterTransferBuffer(std::span<float> buffer) noexcept final {
    _backend.UnregisterTransferBuffer(buffer);
  }

 private:
  IvfBuildBackend& _backend;
  std::vector<size_t> _ks;
};

class ivf_cuda_build_backend_test : public ::testing::Test {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

class ivf_cuda_metric_test : public ::testing::TestWithParam<VectorMetric> {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

class ivf_cuda_quantizer_test
  : public ::testing::TestWithParam<AnnInfo::Quantizer> {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

class ivf_cuda_osq_test
  : public ::testing::TestWithParam<std::tuple<uint32_t, VectorMetric>> {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

struct TqBits {
  uint32_t nb_bits;
  bool half_bit;
};

class ivf_cuda_tq_test : public ::testing::TestWithParam<
                           std::tuple<uint32_t, TqBits, VectorMetric>> {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

struct PqShape {
  uint32_t d;
  uint32_t pq_m;
};

class ivf_cuda_pq_test
  : public ::testing::TestWithParam<std::tuple<PqShape, VectorMetric>> {
 protected:
  void SetUp() final {
    if (!CudaIvfBuildBackend::Available()) {
      GTEST_SKIP() << "no CUDA device";
    }
  }
};

}  // namespace

TEST_P(ivf_cuda_metric_test, assigns_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 5000;
  constexpr size_t k = 100;
  const auto metric = GetParam();
  const auto rows = MakeMetricRows(metric, d, n, 1);
  const auto centroids = MakeMetricRows(metric, d, k, 2);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  std::vector<uint32_t> want;
  std::vector<uint32_t> got;
  for (int round = 0; round < 2; ++round) {
    cpu.FindNearestCentroids(metric, centroids, d, rows, want);
    cuda.FindNearestCentroids(metric, centroids, d, rows, got);
    ExpectNearest(metric, rows, centroids, d, want, got);
  }

  cuda.FindNearestCentroids(metric, std::span{centroids}.first(d), d, rows,
                            got);
  EXPECT_EQ(got, std::vector<uint32_t>(n, 0));
}

TEST_P(ivf_cuda_metric_test, trains_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 4000;
  constexpr uint32_t k = 32;
  const auto metric = GetParam();
  const auto rows = MakeMetricRows(metric, d, n, 3);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  const auto train = [&](IvfBuildBackend& backend) {
    return TrainCentroids(backend, metric, rows.data(), n, k, d, /*seed=*/11,
                          /*niter=*/10, /*nredo=*/1, ClusteringAlgo::Lloyd);
  };
  const auto want = train(cpu);
  const auto got = train(cuda);
  ASSERT_EQ(want.size(), size_t{k} * d);
  ASSERT_EQ(got.size(), want.size());
  for (size_t i = 0; i < want.size(); ++i) {
    EXPECT_NEAR(want[i], got[i], 1e-4f) << "value " << i;
  }

  std::vector<uint32_t> want_ids;
  std::vector<uint32_t> got_ids;
  cpu.FindNearestCentroids(metric, want, d, rows, want_ids);
  cuda.FindNearestCentroids(metric, want, d, rows, got_ids);
  ExpectNearest(metric, rows, want, d, want_ids, got_ids);
  EXPECT_EQ(train(cuda), got);
}

INSTANTIATE_TEST_SUITE_P(metrics, ivf_cuda_metric_test,
                         ::testing::Values(VectorMetric::InnerProduct,
                                           VectorMetric::Cosine,
                                           VectorMetric::L2Sqr,
                                           VectorMetric::L1));

TEST_F(ivf_cuda_build_backend_test,
       trains_lloyd_where_the_cpu_trains_superkmeans) {
  constexpr uint32_t d = 32;
  constexpr size_t n = 2048;
  constexpr size_t k = 512;
  ASSERT_TRUE(UsesSuperKMeans(VectorMetric::L2Sqr, n, k, d));
  const auto rows = MakeRows(d, n, 5);
  const auto trained = [&](IvfBuildBackend& backend) {
    TrainedK recorder{backend};
    CentroidsBuilder::CreateFromSample(recorder, rows, d, VectorMetric::L2Sqr,
                                       {.posting_size = n / k});
    return absl::c_linear_search(recorder.Ks(), k);
  };
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  EXPECT_FALSE(trained(cpu));
  EXPECT_TRUE(trained(cuda));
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

TEST_P(ivf_cuda_quantizer_test, cached_vectors_encode_like_the_cpu) {
  constexpr uint32_t d = 64;
  const auto rows = MakeRows(d, kClusterRows, 8);
  const auto trained = [&] {
    auto writer =
      MakeQuantizerWriter(GetParam(), d, VectorMetric::InnerProduct);
    writer->Train(rows.data(), kClusterRows);
    return writer;
  };
  auto cpu_writer = trained();
  auto cuda_writer = trained();
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  const auto payloads =
    EncodeClusters(*cpu_writer, *cuda_writer, *cache, rows, d, 9);
  EXPECT_EQ(payloads.got, payloads.want);
}

INSTANTIATE_TEST_SUITE_P(
  quantizers, ivf_cuda_quantizer_test,
  ::testing::Values(AnnInfo::Quantizer{.kind = VectorQuantization::SQ8},
                    AnnInfo::Quantizer{.kind = VectorQuantization::RaBitQ,
                                       .nb_bits = kRaBitQMinBits},
                    AnnInfo::Quantizer{.kind = VectorQuantization::TQ,
                                       .nb_bits = kTQMaxBits},
                    AnnInfo::Quantizer{.kind = VectorQuantization::BQ,
                                       .nb_bits = kBQDefaultBits,
                                       .query_bits = kBQDefaultQueryBits}));

TEST_P(ivf_cuda_osq_test, encodes_like_the_cpu) {
  constexpr uint32_t d = 67;
  const auto [bits, metric] = GetParam();
  const auto rows = MakeRows(d, kClusterRows, 11);
  const AnnInfo::Quantizer quant{.kind = VectorQuantization::OSQ,
                                 .nb_bits = bits,
                                 .query_bits = OSQDefaultQueryBits(bits)};
  auto cpu_writer = MakeQuantizerWriter(quant, d, metric);
  auto cuda_writer = MakeQuantizerWriter(quant, d, metric);
  const auto* osq = cuda_writer->Osq();
  ASSERT_NE(osq, nullptr);
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  const auto [want, got] =
    EncodeClusters(*cpu_writer, *cuda_writer, *cache, rows, d, 12);
  ASSERT_EQ(got.size(), kClusterRows * osq->params.record_size);
  ASSERT_EQ(got.size(), want.size());
  for (size_t r = 0; r < kClusterRows; ++r) {
    const uint8_t* w = want.data() + r * osq->params.record_size;
    const uint8_t* g = got.data() + r * osq->params.record_size;
    EXPECT_TRUE(std::equal(g, g + osq->params.code_bytes, w)) << "row " << r;
    std::array<float, 4> want_terms{};
    std::array<float, 4> got_terms{};
    std::memcpy(want_terms.data(), w + osq->params.code_bytes,
                sizeof(want_terms));
    std::memcpy(got_terms.data(), g + osq->params.code_bytes,
                sizeof(got_terms));
    for (size_t t = 0; t < want_terms.size(); ++t) {
      EXPECT_NEAR(got_terms[t], want_terms[t],
                  1e-5f * (1.f + std::fabs(want_terms[t])))
        << "row " << r << " term " << t;
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
  bits, ivf_cuda_osq_test,
  ::testing::Combine(::testing::Values(1u, 2u, 4u, 7u, 8u),
                     ::testing::Values(VectorMetric::InnerProduct,
                                       VectorMetric::L2Sqr)));

TEST_P(ivf_cuda_tq_test, encodes_like_the_cpu) {
  const auto [d, bits, metric] = GetParam();
  const auto rows = MakeRows(d, kClusterRows, 14);
  const AnnInfo::Quantizer quant{.kind = VectorQuantization::TQ,
                                 .nb_bits = bits.nb_bits,
                                 .half_bit = bits.half_bit};
  auto cpu_writer = MakeQuantizerWriter(quant, d, metric);
  auto cuda_writer = MakeQuantizerWriter(quant, d, metric);
  const auto* tq = cuda_writer->Tq();
  ASSERT_NE(tq, nullptr);
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  const auto [want, got] =
    EncodeClusters(*cpu_writer, *cuda_writer, *cache, rows, d, 15);
  constexpr size_t kLanes = quantizers::kFastScanBbs;
  const size_t nsq = quantizers::FastScanNsq(tq->params.m1);
  const size_t codes = kLanes * nsq / 2;
  const size_t group = kLanes * tq->params.record_size;
  ASSERT_EQ(got.size(), (kClusterRows + kLanes - 1) / kLanes * group);
  ASSERT_EQ(got.size(), want.size());
  size_t differ = 0;
  for (size_t r = 0; r < kClusterRows; ++r) {
    const uint8_t* w = want.data() + r / kLanes * group;
    const uint8_t* g = got.data() + r / kLanes * group;
    const size_t lane = r % kLanes;
    bool same = true;
    for (size_t sq = 0; sq < tq->params.m1; ++sq) {
      same &= faiss::pq4_get_packed_element(g, kLanes, nsq, lane, sq) ==
              faiss::pq4_get_packed_element(w, kLanes, nsq, lane, sq);
    }
    if (!same) {
      ++differ;
      continue;
    }
    for (size_t term = 0; term < 2; ++term) {
      const size_t at = codes + (term * kLanes + lane) * sizeof(float);
      float want_term = 0.f;
      float got_term = 0.f;
      std::memcpy(&want_term, w + at, sizeof(float));
      std::memcpy(&got_term, g + at, sizeof(float));
      EXPECT_NEAR(got_term, want_term, 1e-4f * (1.f + std::fabs(want_term)))
        << "row " << r << " term " << term;
    }
  }
  EXPECT_LE(differ, kClusterRows / 1000);
}

INSTANTIATE_TEST_SUITE_P(
  bits, ivf_cuda_tq_test,
  ::testing::Combine(
    ::testing::Values(64u, 67u),
    ::testing::Values(TqBits{1, false}, TqBits{1, true}, TqBits{2, false},
                      TqBits{3, false}, TqBits{4, false}),
    ::testing::Values(VectorMetric::InnerProduct, VectorMetric::L2Sqr)));

TEST_P(ivf_cuda_pq_test, encodes_like_the_cpu) {
  const auto [shape, metric] = GetParam();
  const uint32_t d = shape.d;
  const auto rows = MakeRows(d, kClusterRows, 17);
  const AnnInfo::Quantizer quant{.kind = VectorQuantization::PQ,
                                 .pq_m = shape.pq_m};
  const auto trained = [&] {
    auto writer = MakeQuantizerWriter(quant, d, metric);
    writer->Train(rows.data(), kClusterRows);
    return writer;
  };
  auto cpu_writer = trained();
  auto cuda_writer = trained();
  const auto* pq = cuda_writer->Pq();
  ASSERT_NE(pq, nullptr);
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);
  const auto [want, got] =
    EncodeClusters(*cpu_writer, *cuda_writer, *cache, rows, d, 18);
  constexpr size_t kLanes = quantizers::kFastScanBbs;
  const size_t nsq = quantizers::FastScanNsq(pq->params.m);
  const size_t codes = kLanes * nsq / 2;
  const size_t group = codes + (pq->params.l2 ? kLanes * sizeof(float) : 0);
  ASSERT_EQ(got.size(), (kClusterRows + kLanes - 1) / kLanes * group);
  ASSERT_EQ(got.size(), want.size());
  size_t differ = 0;
  for (size_t r = 0; r < kClusterRows; ++r) {
    const uint8_t* w = want.data() + r / kLanes * group;
    const uint8_t* g = got.data() + r / kLanes * group;
    const size_t lane = r % kLanes;
    bool same = true;
    for (size_t sq = 0; sq < pq->params.m; ++sq) {
      same &= faiss::pq4_get_packed_element(g, kLanes, nsq, lane, sq) ==
              faiss::pq4_get_packed_element(w, kLanes, nsq, lane, sq);
    }
    if (!same) {
      ++differ;
      continue;
    }
    if (pq->params.l2) {
      float want_norm = 0.f;
      float got_norm = 0.f;
      std::memcpy(&want_norm, w + codes + lane * sizeof(float), sizeof(float));
      std::memcpy(&got_norm, g + codes + lane * sizeof(float), sizeof(float));
      EXPECT_NEAR(got_norm, want_norm, 1e-5f * (1.f + std::fabs(want_norm)))
        << "row " << r;
    }
  }
  EXPECT_LE(differ, kClusterRows / 1000);
}

INSTANTIATE_TEST_SUITE_P(
  shapes, ivf_cuda_pq_test,
  ::testing::Combine(::testing::Values(PqShape{64, 32}, PqShape{64, 16},
                                       PqShape{64, 4}, PqShape{66, 33}),
                     ::testing::Values(VectorMetric::InnerProduct,
                                       VectorMetric::L2Sqr)));

// Clusters cut Panorama batches anywhere: the chunks end on a batch boundary,
// straddle one, exceed a gather batch and leave a padded tail.
TEST_F(ivf_cuda_build_backend_test, cached_vectors_pack_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 4000;
  constexpr std::array<size_t, 5> kChunks{5, 1019, 1, 2300, 675};
  const auto rows = MakeRows(d, n, 8);
  const auto ids = Shuffled(n, 9);
  const auto ordered = Gathered(rows, ids, d);
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto cpu_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  auto cuda_writer = MakeQuantizerWriter(none, d, VectorMetric::InnerProduct);
  cpu_writer->Train(rows.data(), n);
  cuda_writer->Train(rows.data(), n);
  ASSERT_NE(cuda_writer->PackedLayout(), nullptr);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda{d};
  auto cache = Cache(cuda, rows, d);
  ASSERT_NE(cache, nullptr);

  duckdb::MemoryStream want;
  duckdb::MemoryStream got;
  size_t off = 0;
  for (const size_t m : kChunks) {
    cpu.EncodePayload(*cpu_writer, want, ordered.data() + off * d, m);
    cache->EncodePayload(*cuda_writer, got, std::span{ids}.subspan(off, m));
    ASSERT_EQ(cuda_writer->PendingLanes(), cpu_writer->PendingLanes()) << off;
    off += m;
  }
  ASSERT_EQ(off, n);
  ASSERT_NE(cuda_writer->PendingLanes(), 0);
  cpu_writer->Finish(want);
  cache->FinishPayload(*cuda_writer, got);
  EXPECT_EQ(cuda_writer->PendingLanes(), 0);

  const auto want_floats = Payload(want);
  const auto got_floats = Payload(got);
  ASSERT_EQ(want_floats.size(), got_floats.size());
  for (size_t i = 0; i < want_floats.size(); ++i) {
    ASSERT_NEAR(want_floats[i], got_floats[i],
                1e-5f * (1.f + std::fabs(want_floats[i])))
      << "float " << i;
  }
}

TEST_F(ivf_cuda_build_backend_test,
       pins_the_transfer_buffer_until_unregistered) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 2048;
  constexpr size_t k = 100;
  auto rows = MakeRows(d, n, 10);
  const auto centroids = MakeRows(d, k, 11);
  CudaIvfBuildBackend cuda{d};
  std::vector<uint32_t> got;
  for (int round = 0; round < 2; ++round) {
    cuda.RegisterTransferBuffer(rows);
    EXPECT_EQ(MemoryType(rows.data()), cudaMemoryTypeHost);
    cuda.FindNearestCentroids(VectorMetric::InnerProduct, centroids, d, rows,
                              got);
    EXPECT_EQ(got.size(), n);
    cuda.UnregisterTransferBuffer(rows);
    EXPECT_EQ(MemoryType(rows.data()), cudaMemoryTypeUnregistered);
  }
}
