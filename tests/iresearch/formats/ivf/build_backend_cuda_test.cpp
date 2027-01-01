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
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <cuda_runtime_api.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/build_backend_cuda.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/payload_loader.hpp"
#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/cuda/tree_search.hpp"
#include "iresearch/formats/ivf/cuda/vector_cache.hpp"
#include "iresearch/formats/ivf/knn.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/utils/basic_types.hpp"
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

std::vector<uint32_t> Shuffled(size_t n, uint32_t seed) {
  std::vector<uint32_t> order(n);
  std::iota(order.begin(), order.end(), 0);
  std::shuffle(order.begin(), order.end(), std::mt19937{seed});
  return order;
}

std::vector<doc_id_t> DocsWithGaps(std::span<const uint32_t> order) {
  std::vector<doc_id_t> docs;
  docs.reserve(order.size());
  for (const uint32_t row : order) {
    docs.push_back(static_cast<doc_id_t>(1 + row + row / 3));
  }
  return docs;
}

std::vector<float> Gathered(std::span<const float> rows,
                            std::span<const uint32_t> order, uint32_t d) {
  std::vector<float> out;
  out.reserve(rows.size());
  for (const uint32_t row : order) {
    const auto values = rows.subspan(size_t{row} * d, d);
    out.insert(out.end(), values.begin(), values.end());
  }
  return out;
}

class HostRows final : public IvfPayloadRows {
 public:
  HostRows(std::span<const float> rows, uint32_t d) : _rows{rows}, _d{d} {}

  const float* Read(size_t first, size_t n) final {
    ++_reads;
    return _rows.subspan(first * _d, n * _d).data();
  }

  size_t Reads() const noexcept { return _reads; }

 private:
  std::span<const float> _rows;
  uint32_t _d;
  size_t _reads = 0;
};

std::vector<float> Payload(duckdb::MemoryStream& file) {
  std::vector<float> floats(file.GetPosition() / sizeof(float));
  std::memcpy(floats.data(), file.GetData(), floats.size() * sizeof(float));
  return floats;
}

class RowsAsCentroids final : public IvfTrainer {
 public:
  IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t /*niter*/,
                    uint32_t /*seed*/) final {
    IvfClusters clusters{.centroids = {rows.begin(), rows.end()},
                         .assigned = std::vector<uint32_t>(k)};
    std::iota(clusters.assigned.begin(), clusters.assigned.end(), 0);
    return clusters;
  }
};

CentroidsBuilder FlatTree(std::span<const float> centroids, uint32_t d) {
  RowsAsCentroids trainer;
  auto tree = CentroidsBuilder::CreateFromSample(
    trainer, {centroids.begin(), centroids.end()}, d,
    VectorMetric::InnerProduct,
    {.posting_size = 1, .max_fanout = centroids.size() / d});
  EXPECT_EQ(tree.Nodes().size(), 1);
  EXPECT_EQ(tree.NumClusters(), centroids.size() / d);
  return tree;
}

class UnevenGroups final : public IvfTrainer {
 public:
  explicit UnevenGroups(uint32_t d) : _d{d} {}

  IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t /*niter*/,
                    uint32_t /*seed*/) final {
    const size_t n = rows.size() / _d;
    IvfClusters clusters{.centroids = std::vector<float>(size_t{k} * _d),
                         .assigned = std::vector<uint32_t>(n)};
    for (size_t i = 0; i < n; ++i) {
      const size_t cluster = i * i * k / (n * n);
      clusters.assigned[i] = static_cast<uint32_t>(cluster);
      std::copy_n(rows.data() + i * _d, _d,
                  clusters.centroids.data() + cluster * _d);
    }
    return clusters;
  }

 private:
  uint32_t _d;
};

std::vector<uint32_t> Descend(const CentroidsBuilder& tree, uint32_t d,
                              std::span<const float> rows) {
  const auto nodes = tree.Nodes();
  std::vector<uint32_t> first_cluster;
  uint32_t clusters = 0;
  for (const auto& node : nodes) {
    first_cluster.push_back(clusters);
    clusters += static_cast<uint32_t>(node.Rows(d));
  }
  std::vector<uint32_t> out;
  for (; !rows.empty(); rows = rows.subspan(d)) {
    size_t node = 0;
    size_t child = 0;
    uint32_t cluster = 0;
    do {
      node = child;
      float best = -std::numeric_limits<float>::infinity();
      for (size_t c = 0; c < nodes[node].Rows(d); ++c) {
        const float score =
          Dot(rows.data(), nodes[node].centroids.data() + c * d, d);
        if (score > best) {
          best = score;
          cluster = first_cluster[node] + static_cast<uint32_t>(c);
          child = nodes[node].children[c];
        }
      }
    } while (child != 0);
    out.push_back(cluster);
  }
  return out;
}

std::vector<uint32_t> Assign(IvfAssigner& assigner,
                             std::span<const float> rows) {
  std::vector<float> batch{rows.begin(), rows.end()};
  const auto [ids, perm] = assigner.Assign(batch, {});
  std::vector<uint32_t> out(ids.size());
  for (size_t i = 0; i < ids.size(); ++i) {
    out[perm[i]] = static_cast<uint32_t>(ids[i]);
  }
  return out;
}

std::vector<uint32_t> Assign(IvfBuildBackend& backend,
                             const CentroidsBuilder& tree, uint32_t d,
                             std::span<const float> rows) {
  const auto assigner = backend.Make(
    IvfAssign{VectorMetric::InnerProduct, d, &tree, rows.size() / d, {}});
  return Assign(*assigner, rows);
}

IvfClusters Train(IvfBuildBackend& backend, std::span<const float> rows,
                  uint32_t d, uint32_t k) {
  return backend.Make(IvfTrain{VectorMetric::InnerProduct, d})
    ->Train(rows, k, /*niter=*/10, /*seed=*/11);
}

void AssignInChunks(IvfBuildBackend& backend, std::span<const float> rows,
                    uint32_t d, size_t max_rows) {
  const auto tree = FlatTree(rows.first(4 * d), d);
  const auto assigner =
    backend.Make(IvfAssign{VectorMetric::InnerProduct, d, &tree, max_rows, {}});
  while (!rows.empty()) {
    const auto chunk = rows.first(std::min(rows.size(), size_t{1100} * d));
    Assign(*assigner, chunk);
    rows = rows.subspan(chunk.size());
  }
}

std::vector<float> EncodeChunks(IvfBuildBackend& backend,
                                QuantizerWriter& writer, IvfPayloadRows& rows,
                                std::span<const doc_id_t> docs, uint32_t d) {
  constexpr std::array<size_t, 5> kChunks{7, 2048, 1, 900, 44};
  const auto encoder = backend.Make(IvfEncode{d, &writer, &rows, docs});
  duckdb::MemoryStream file;
  size_t off = 0;
  for (const size_t m : kChunks) {
    encoder->Encode(file, off, m);
    off += m;
  }
  EXPECT_EQ(off, docs.size());
  encoder->Finish(file);
  EXPECT_EQ(writer.PendingLanes(), 0);
  return Payload(file);
}

struct Encoded {
  std::unique_ptr<QuantizerWriter> writer;
  std::vector<float> payload;
  size_t reads;
};

Encoded Encode(IvfBuildBackend& backend, std::span<const float> rows,
               std::span<const uint32_t> order, uint32_t d) {
  auto writer = MakeQuantizerWriter({.kind = VectorQuantization::None}, d,
                                    VectorMetric::InnerProduct);
  writer->Train(rows.data(), rows.size() / d);
  const auto ordered = Gathered(rows, order, d);
  HostRows source{ordered, d};
  auto payload = EncodeChunks(backend, *writer, source, DocsWithGaps(order), d);
  return {std::move(writer), std::move(payload), source.Reads()};
}

void ExpectNear(std::span<const float> want, std::span<const float> got) {
  ASSERT_EQ(want.size(), got.size());
  for (size_t i = 0; i < want.size(); ++i) {
    ASSERT_NEAR(want[i], got[i], 1e-5f * (1.f + std::fabs(want[i])))
      << "float " << i;
  }
}

template<typename T>
auto PageLock(std::vector<T>& values) {
  EXPECT_EQ(cudaHostRegister(values.data(), values.size() * sizeof(T),
                             cudaHostRegisterDefault),
            cudaSuccess);
  return absl::MakeCleanup(
    [data = values.data()] { cudaHostUnregister(data); });
}

template<typename Status>
bool OutOfMemory(void (*check)(Status, std::string_view), Status status) {
  try {
    check(status, "allocating vectors");
  } catch (const IvfBackendException& e) {
    return e.OutOfMemory();
  }
  ADD_FAILURE() << "no exception for status " << status;
  return false;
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
  CudaIvfBuildBackend cuda;
  const auto tree = FlatTree(centroids, d);
  const auto want = Assign(cpu, tree, d, rows);
  const auto assigner =
    cuda.Make(IvfAssign{VectorMetric::InnerProduct, d, &tree, 2 * n, {}});
  ExpectNearTies(rows, centroids, d, want, Assign(*assigner, rows));

  constexpr size_t kTail = 700;
  const auto tail = std::span{rows}.last(kTail * d);
  ExpectNearTies(tail, centroids, d, {want.end() - kTail, want.end()},
                 Assign(*assigner, tail));

  const auto single = FlatTree(std::span{centroids}.first(d), d);
  EXPECT_EQ(Assign(cuda, single, d, rows), std::vector<uint32_t>(n, 0));
}

TEST_F(ivf_cuda_build_backend_test, descends_to_the_nearest_leaf) {
  constexpr size_t n = 4000;
  constexpr size_t kTooManyRows = size_t{1} << 40;
  constexpr std::array<size_t, 4> kChunks{2048, 1, 7, 1944};
  for (const uint32_t d : {8U, 40U, 64U}) {
    SCOPED_TRACE(d);
    std::mt19937 rng{d};
    std::uniform_int_distribution<int> small{-2, 2};
    std::vector<float> rows(n * d);
    for (float& v : rows) {
      v = static_cast<float>(small(rng));
    }
    UnevenGroups trainer{d};
    const auto tree = CentroidsBuilder::CreateFromSample(
      trainer, rows, d, VectorMetric::InnerProduct,
      {.posting_size = 100, .max_fanout = 40});
    const auto& root = tree.Nodes()[0];
    const auto root_leaves = absl::c_count(root.children, 0);
    EXPECT_GT(root_leaves, 0);
    EXPECT_LT(root_leaves, root.children.size());

    const auto want = Descend(tree, d, rows);
    if (d == 8) {
      CpuIvfBuildBackend cpu;
      EXPECT_EQ(Assign(cpu, tree, d, rows), want);
    }
    const auto root_size = root.Rows(d);
    EXPECT_GT(absl::c_count_if(
                want, [&](uint32_t cluster) { return cluster < root_size; }),
              0);
    EXPECT_GT(*absl::c_max_element(want), root_size);

    for (const size_t max_rows : {n, kTooManyRows}) {
      SCOPED_TRACE(max_rows);
      CudaIvfBuildBackend cuda;
      const auto assigner = cuda.Make(
        IvfAssign{VectorMetric::InnerProduct, d, &tree, max_rows, {}});
      std::vector<uint32_t> got;
      for (const size_t chunk : kChunks) {
        const auto ids =
          Assign(*assigner, std::span{rows}.subspan(got.size() * d, chunk * d));
        got.insert(got.end(), ids.begin(), ids.end());
      }
      EXPECT_EQ(got, want);
    }
  }
}

TEST_F(ivf_cuda_build_backend_test, pins_the_buffer_while_assigning) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 2048;
  constexpr size_t k = 100;
  const auto rows = MakeRows(d, n, 20);
  const auto centroids = MakeRows(d, k, 21);
  auto buffer = rows;
  const auto memory_type = [&] {
    cudaPointerAttributes attributes{};
    EXPECT_EQ(cudaPointerGetAttributes(&attributes, buffer.data()),
              cudaSuccess);
    return attributes.type;
  };
  const auto tree = FlatTree(centroids, d);
  CudaIvfBuildBackend cuda;
  const auto want = Assign(cuda, tree, d, rows);
  for (int round = 0; round < 2; ++round) {
    auto assigner =
      cuda.Make(IvfAssign{VectorMetric::InnerProduct, d, &tree, n, buffer});
    EXPECT_EQ(memory_type(), cudaMemoryTypeHost);
    const auto got = assigner->Assign(buffer, {});
    EXPECT_TRUE(absl::c_equal(got.ids, want));
    assigner.reset();
    EXPECT_EQ(memory_type(), cudaMemoryTypeUnregistered);
  }
}

TEST_F(ivf_cuda_build_backend_test, assigns_across_tiles_like_the_cpu) {
  constexpr uint32_t d = 8;
  constexpr size_t n = 9001;
  constexpr size_t k = 8195;
  const auto rows = MakeRows(d, n, 6);
  const auto centroids = MakeRows(d, k, 7);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda;
  const auto tree = FlatTree(centroids, d);
  ExpectNearTies(rows, centroids, d, Assign(cpu, tree, d, rows),
                 Assign(cuda, tree, d, rows));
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
  CudaIvfBuildBackend cuda;
  const auto tree = FlatTree(centroids, d);
  EXPECT_EQ(Assign(cpu, tree, d, rows), lowest);
  EXPECT_EQ(Assign(cuda, tree, d, rows), lowest);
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
    EXPECT_TRUE(e.OutOfMemory());
  }
  EXPECT_FALSE(
    cuda::TryAllocateDevice<float>(kTooManyFloats, "allocating vectors"));
  EXPECT_TRUE(buffer.Reserve(kFloats, "allocating vectors"));
}

TEST_F(ivf_cuda_build_backend_test, leaves_memory_beside_the_cache) {
  constexpr uint32_t d = 1024;
  const size_t free = cuda::FreeDeviceBytes();
  if (free < 2 * cuda::kReservedDeviceBytes) {
    GTEST_SKIP() << "the device is busy";
  }
  const size_t rows =
    (free - cuda::kReservedDeviceBytes / 2) / (d * sizeof(float));
  EXPECT_FALSE((cuda::VectorCache{rows, d}.Append(1)));
  EXPECT_TRUE((cuda::VectorCache{1, d}.Append(1)));
}

TEST_F(ivf_cuda_build_backend_test, tells_out_of_memory_from_other_errors) {
  EXPECT_TRUE(OutOfMemory(cuda::CheckCuda, cudaErrorMemoryAllocation));
  EXPECT_FALSE(OutOfMemory(cuda::CheckCuda, cudaErrorInvalidValue));
  EXPECT_TRUE(OutOfMemory(cuda::CheckBlas, CUBLAS_STATUS_ALLOC_FAILED));
  EXPECT_FALSE(OutOfMemory(cuda::CheckBlas, CUBLAS_STATUS_INVALID_VALUE));
}

TEST_F(ivf_cuda_build_backend_test,
       runs_the_next_stage_after_running_out_of_memory) {
  constexpr size_t kTooManyBytes = size_t{1} << 45;
  constexpr uint32_t d = 64;
  const auto rows = MakeRows(d, /*n=*/3000, 14);
  const auto centroids = MakeRows(d, /*n=*/32, 15);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda;
  EXPECT_THROW(cuda::DeviceAllocate(kTooManyBytes, "allocating vectors"),
               IvfBackendException);
  const auto tree = FlatTree(centroids, d);
  ExpectNearTies(rows, centroids, d, Assign(cpu, tree, d, rows),
                 Assign(cuda, tree, d, rows));
}

TEST_F(ivf_cuda_build_backend_test, finishes_copies_before_an_error) {
  if (!duckdb::FaultPoints::Arm("irs::cuda::FlatSearch::Assign") ||
      !duckdb::FaultPoints::Arm("irs::cuda::FlatSearch::AssignSample") ||
      !duckdb::FaultPoints::Arm("irs::cuda::TreeSearch::Assign")) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  constexpr uint32_t d = 1024;
  constexpr size_t n = 8192;
  constexpr float kNoScore = std::numeric_limits<float>::infinity();
  constexpr uint32_t kNoCentroid = std::numeric_limits<uint32_t>::max();
  const auto rows = MakeRows(d, n, 13);
  cuda::Context context{CUBLAS_DEFAULT_MATH};
  cuda::FlatSearch search{context, d};
  search.LoadSample(rows.data(), n);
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
    search.LoadCentroids(rows.data(), n);
    EXPECT_THROW(search.AssignSample(out), IvfBackendException);
    EXPECT_EQ(absl::c_count(out, kNoCentroid), 0);
  }
  {
    std::vector<uint32_t> out(n, kNoCentroid);
    const auto lock = PageLock(out);
    const auto tree = FlatTree(rows, d);
    cuda::TreeSearch leaves{tree.Nodes(), d};
    EXPECT_THROW(leaves.Assign(rows.data(), n, /*cached=*/nullptr, out),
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
  cuda::Context context{CUBLAS_DEFAULT_MATH};
  cuda::FlatSearch search{context, d};
  search.LoadSample(rows.data(), n);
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
}

TEST_F(ivf_cuda_build_backend_test, trains_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr uint32_t k = 32;
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda;
  const auto trainer = cuda.Make(IvfTrain{VectorMetric::InnerProduct, d});
  for (const size_t n : {size_t{4000}, size_t{1500}}) {
    SCOPED_TRACE(n);
    const auto rows = MakeRows(d, n, 3);
    const auto want = Train(cpu, rows, d, k);
    const auto got = trainer->Train(rows, k, /*niter=*/10, /*seed=*/11);
    ASSERT_EQ(want.centroids.size(), size_t{k} * d);
    ASSERT_EQ(got.centroids.size(), want.centroids.size());
    for (size_t i = 0; i < want.centroids.size(); ++i) {
      EXPECT_NEAR(want.centroids[i], got.centroids[i], 1e-4f) << "value " << i;
    }
    ExpectNearTies(rows, want.centroids, d, want.assigned, got.assigned);
  }
}

TEST_F(ivf_cuda_build_backend_test, trains_a_centroid_per_row) {
  constexpr uint32_t d = 64;
  constexpr uint32_t n = 40;
  const auto rows = MakeRows(d, n, 13);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda;
  const auto want = Train(cpu, rows, d, n);
  const auto got = Train(cuda, rows, d, n);
  EXPECT_EQ(got.centroids, rows);
  EXPECT_EQ(got.centroids, want.centroids);
  ExpectNearTies(rows, want.centroids, d, want.assigned, got.assigned);
}

TEST_F(ivf_cuda_build_backend_test, encodes_like_the_cpu) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 4);
  const auto order = Shuffled(n, 14);
  CpuIvfBuildBackend cpu;
  CudaIvfBuildBackend cuda;
  const auto want = Encode(cpu, rows, order, d);
  const auto got = Encode(cuda, rows, order, d);
  ASSERT_NE(got.writer->Rotation(), nullptr);
  EXPECT_NE(got.reads, 0);
  ExpectNear(want.payload, got.payload);
}

TEST_F(ivf_cuda_build_backend_test, encodes_assigned_rows_without_reading) {
  constexpr size_t n = 3000;
  const auto order = Shuffled(n, 9);
  for (const uint32_t d : {32U, 64U, 65U}) {
    SCOPED_TRACE(d);
    const auto rows = MakeRows(d, n, 8);
    CpuIvfBuildBackend cpu;
    CudaIvfBuildBackend cuda;
    AssignInChunks(cuda, rows, d, n + 5);
    const auto want = Encode(cpu, rows, order, d);
    const auto got = Encode(cuda, rows, order, d);
    EXPECT_EQ(got.writer->Rotation() != nullptr, d != 32);
    EXPECT_EQ(got.reads, 0);
    ExpectNear(want.payload, got.payload);
  }
}

TEST_F(ivf_cuda_build_backend_test, the_cpu_finishes_a_started_payload) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 4000;
  constexpr std::array<size_t, 6> kChunks{5, 1019, 1, 2048, 700, 227};
  const auto rows = MakeRows(d, n, 18);
  const auto order = Shuffled(n, 19);
  const auto docs = DocsWithGaps(order);
  const auto ordered = Gathered(rows, order, d);
  const auto encode = [&](size_t cuda_chunks) {
    auto writer = MakeQuantizerWriter({.kind = VectorQuantization::None}, d,
                                      VectorMetric::InnerProduct);
    writer->Train(rows.data(), n);
    HostRows source{ordered, d};
    const IvfEncode stage{d, writer.get(), &source, docs};
    CudaIvfBuildBackend cuda;
    AssignInChunks(cuda, rows, d, n);
    auto encoder =
      cuda_chunks == 0 ? CpuIvfBuildBackend{}.Make(stage) : cuda.Make(stage);
    duckdb::MemoryStream file;
    size_t off = 0;
    for (size_t i = 0; i < kChunks.size(); ++i) {
      if (i != 0 && i == cuda_chunks) {
        encoder = CpuIvfBuildBackend{}.Make(stage);
      }
      encoder->Encode(file, off, kChunks[i]);
      off += kChunks[i];
    }
    EXPECT_NE(writer->PendingLanes(), 0);
    if (cuda_chunks == kChunks.size()) {
      encoder = CpuIvfBuildBackend{}.Make(stage);
    }
    encoder->Finish(file);
    EXPECT_EQ(writer->PendingLanes(), 0);
    return Payload(file);
  };
  const auto want = encode(0);
  for (size_t cuda_chunks = 1; cuda_chunks <= kChunks.size(); ++cuda_chunks) {
    SCOPED_TRACE(cuda_chunks);
    ExpectNear(want, encode(cuda_chunks));
  }
}

TEST_F(ivf_cuda_build_backend_test, reads_rows_the_cache_does_not_hold) {
  constexpr uint32_t d = 64;
  constexpr size_t n = 3000;
  constexpr size_t kTooManyRows = size_t{1} << 40;
  const auto rows = MakeRows(d, n, 15);
  const auto order = Shuffled(n, 16);
  CpuIvfBuildBackend cpu;
  const auto want = Encode(cpu, rows, order, d);
  const auto expect_read = [&](std::span<const float> assigned,
                               size_t max_rows) {
    CudaIvfBuildBackend cuda;
    AssignInChunks(cuda, assigned, d, max_rows);
    const auto got = Encode(cuda, rows, order, d);
    EXPECT_NE(got.reads, 0);
    ExpectNear(want.payload, got.payload);
  };
  expect_read(rows, kTooManyRows);
  expect_read(std::span{rows}.first(1100 * d), n);
}

TEST_F(ivf_cuda_build_backend_test, loads_rows_before_the_next_read) {
  constexpr uint32_t d = 1024;
  constexpr uint32_t n = cuda::kPayloadBatch;
  const auto rows = MakeRows(d, n, 22);
  auto buffer = rows;
  const auto lock = PageLock(buffer);
  HostRows source{buffer, d};
  cuda::Context context{CUBLAS_DEFAULT_MATH};
  cuda::PayloadLoader loader{
    context, IvfEncode{d, /*qw=*/nullptr, &source, {}}, {}};
  ASSERT_EQ(cudaLaunchHostFunc(
              context.Stream(),
              [](void*) { absl::SleepFor(absl::Milliseconds(50)); }, nullptr),
            cudaSuccess);
  const float* batch = loader.Load(0, n);
  absl::c_fill(buffer, 0.f);
  std::vector<float> got(rows.size());
  ASSERT_EQ(cudaMemcpyAsync(got.data(), batch, got.size() * sizeof(float),
                            cudaMemcpyDeviceToHost, context.Stream()),
            cudaSuccess);
  context.Synchronize("downloading the batch");
  EXPECT_EQ(got, rows);
}

TEST_F(ivf_cuda_build_backend_test, encodes_unrotated_rows_unchanged) {
  constexpr uint32_t d = 32;
  constexpr size_t n = 3000;
  const auto rows = MakeRows(d, n, 5);
  const auto order = Shuffled(n, 17);
  CudaIvfBuildBackend cuda;
  const auto got = Encode(cuda, rows, order, d);
  ASSERT_EQ(got.writer->Rotation(), nullptr);
  EXPECT_EQ(got.payload, Gathered(rows, order, d));
}
