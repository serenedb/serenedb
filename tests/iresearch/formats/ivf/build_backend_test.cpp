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
#include <cstdint>
#include <memory>
#include <random>
#include <span>
#include <stdexcept>
#include <vector>

#include "iresearch/formats/ivf/build_backend.hpp"
#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "tests/iresearch/tests_shared.hpp"

using namespace irs;

namespace {

constexpr uint32_t kDim = 64;
constexpr size_t kRows = 3000;
constexpr size_t kClusters = 16;
constexpr std::array<size_t, 4> kChunks{7, 2048, 1, 944};

std::vector<float> MakeRows(size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> rows(n * kDim);
  for (float& v : rows) {
    v = nd(rng);
  }
  return rows;
}

template<typename Exception>
class FailingBackend final : public IvfBuildBackend {
 public:
  FailingBackend(size_t working_calls, bool& destroyed)
    : _working_calls{working_calls}, _destroyed{destroyed} {}

  ~FailingBackend() final { _destroyed = true; }

  std::vector<float> TrainKMeans(const float* rows, size_t n, size_t d,
                                 size_t k, const KMeansParams& params) final {
    Call();
    return _cpu.TrainKMeans(rows, n, d, k, params);
  }

  void FindNearestCentroids(VectorMetric metric,
                            std::span<const float> centroids, size_t d,
                            std::span<const float> rows,
                            std::vector<uint32_t>& out) final {
    Call();
    _cpu.FindNearestCentroids(metric, centroids, d, rows, out);
  }

  void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                     const float* rows, size_t n) final {
    Call();
    _cpu.EncodePayload(qw, out, rows, n);
  }

 private:
  void Call() {
    if (_working_calls == 0) {
      throw Exception{"injected failure"};
    }
    --_working_calls;
  }

  CpuIvfBuildBackend _cpu;
  size_t _working_calls;
  bool& _destroyed;
};

std::vector<uint32_t> Cluster(IvfBuildBackend& backend,
                              const std::vector<float>& rows) {
  const auto centroids =
    backend.TrainKMeans(rows.data(), kRows, kDim, kClusters,
                        {.niter = 5, .seed = 11, .inner_product = true});
  std::vector<uint32_t> assigned;
  backend.FindNearestCentroids(VectorMetric::InnerProduct, centroids, kDim,
                               rows, assigned);
  return assigned;
}

std::vector<uint8_t> Encode(std::unique_ptr<IvfBuildBackend>& backend,
                            const std::vector<float>& rows) {
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto writer = MakeQuantizerWriter(none, kDim, VectorMetric::InnerProduct);
  writer->Train(rows.data(), kRows);
  duckdb::MemoryStream file;
  size_t off = 0;
  for (const size_t m : kChunks) {
    RunWithCpuFallback(backend, [&](IvfBuildBackend& current) {
      current.EncodePayload(*writer, file, rows.data() + off * kDim, m);
    });
    off += m;
  }
  EXPECT_EQ(off, kRows);
  writer->Finish(file);
  return {file.GetData(), file.GetData() + file.GetPosition()};
}

}  // namespace

TEST(ivf_build_backend_test, repeats_failed_work_on_the_cpu) {
  const auto rows = MakeRows(kRows, 1);
  CpuIvfBuildBackend cpu;
  const auto want = Cluster(cpu, rows);
  for (size_t working_calls = 0; working_calls < 2; ++working_calls) {
    bool destroyed = false;
    std::unique_ptr<IvfBuildBackend> backend =
      std::make_unique<FailingBackend<IvfBackendException>>(working_calls,
                                                            destroyed);
    std::vector<bool> destroyed_before_run;
    std::vector<uint32_t> got;
    RunWithCpuFallback(backend, [&](IvfBuildBackend& current) {
      destroyed_before_run.push_back(destroyed);
      got = Cluster(current, rows);
    });
    EXPECT_EQ(destroyed_before_run, (std::vector<bool>{false, true}));
    EXPECT_EQ(got, want);
    EXPECT_EQ(Cluster(*backend, rows), want);
  }
}

TEST(ivf_build_backend_test, repeats_only_the_failed_chunk) {
  const auto rows = MakeRows(kRows, 2);
  std::unique_ptr<IvfBuildBackend> cpu = std::make_unique<CpuIvfBuildBackend>();
  const auto want = Encode(cpu, rows);
  ASSERT_FALSE(want.empty());
  for (size_t working_calls = 0; working_calls <= kChunks.size();
       ++working_calls) {
    bool destroyed = false;
    std::unique_ptr<IvfBuildBackend> backend =
      std::make_unique<FailingBackend<IvfBackendException>>(working_calls,
                                                            destroyed);
    EXPECT_EQ(Encode(backend, rows), want) << working_calls;
    EXPECT_EQ(destroyed, working_calls < kChunks.size()) << working_calls;
  }
}

TEST(ivf_build_backend_test, passes_other_exceptions_on) {
  const auto rows = MakeRows(kRows, 3);
  bool destroyed = false;
  std::unique_ptr<IvfBuildBackend> backend =
    std::make_unique<FailingBackend<std::runtime_error>>(1, destroyed);
  size_t runs = 0;
  EXPECT_THROW(RunWithCpuFallback(backend,
                                  [&](IvfBuildBackend& current) {
                                    ++runs;
                                    Cluster(current, rows);
                                  }),
               std::runtime_error);
  EXPECT_EQ(runs, 1);
  EXPECT_FALSE(destroyed);
}
