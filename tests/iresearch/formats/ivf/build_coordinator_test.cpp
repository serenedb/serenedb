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
#include <cstdint>
#include <cstring>
#include <memory>
#include <numeric>
#include <random>
#include <span>
#include <stdexcept>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/build_coordinator.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/ivf/writer.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

using namespace irs;

namespace {

constexpr uint32_t kDim = 64;
constexpr size_t kRows = 3000;
constexpr uint32_t kClusters = 16;
constexpr std::array<size_t, 2> kNodes{2000, 1000};
constexpr std::array<size_t, 4> kChunks{7, 2048, 1, 944};
constexpr uint32_t kAccelerated = 1000;
constexpr IvfTrain kTrain{.metric = VectorMetric::InnerProduct, .d = kDim};

constexpr size_t kFirstTrain = 1;
constexpr size_t kFirstAssign = kFirstTrain + kNodes.size() + 1;
constexpr size_t kFirstEncode = kFirstAssign + kChunks.size() + 1;
constexpr size_t kSteps = kFirstEncode + kChunks.size() + 1;

std::vector<float> MakeRows(size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> rows(n * kDim);
  for (float& v : rows) {
    v = nd(rng);
  }
  return rows;
}

template<typename Id>
std::vector<Id> Mark(std::vector<Id> ids) {
  for (Id& id : ids) {
    id += kAccelerated;
  }
  return ids;
}

class HostRows final : public IvfPayloadRows {
 public:
  explicit HostRows(std::span<const float> rows) : _rows{rows} {}

  const float* Read(size_t first, size_t n) final {
    return _rows.subspan(first * kDim, n * kDim).data();
  }

 private:
  std::span<const float> _rows;
};

struct Trace {
  size_t steps = 0;
  size_t strategies = 0;
  size_t max_strategies = 0;
  bool destroyed = false;
};

struct OutOfMemory final : IvfBackendException {
  explicit OutOfMemory(const char* what)
    : IvfBackendException{what, /*out_of_memory=*/true} {}
};

template<typename Exception>
class FailingBackend final : public IvfBuildBackend {
 public:
  FailingBackend(size_t working_steps, Trace& trace, size_t failures = 1)
    : _working_steps{working_steps}, _failures{failures}, _trace{trace} {}

  ~FailingBackend() final {
    EXPECT_EQ(_trace.strategies, 0);
    _trace.destroyed = true;
  }

  std::unique_ptr<IvfTrainer> Make(const IvfTrain& stage) final {
    return MakeStrategy<Trainer>(stage);
  }

  std::unique_ptr<IvfAssigner> Make(const IvfAssign& stage) final {
    return MakeStrategy<Assigner>(stage);
  }

  std::unique_ptr<IvfEncoder> Make(const IvfEncode& stage) final {
    Step();
    return std::make_unique<Encoder>(*this, CpuIvfBuildBackend{}.Make(stage),
                                     *stage.qw);
  }

 private:
  template<typename Interface>
  class Strategy : public Interface {
   public:
    Strategy(FailingBackend& backend, std::unique_ptr<Interface> cpu)
      : _backend{backend}, _cpu{std::move(cpu)} {
      auto& trace = _backend._trace;
      trace.max_strategies = std::max(trace.max_strategies, ++trace.strategies);
    }

    ~Strategy() override { --_backend._trace.strategies; }

   protected:
    FailingBackend& _backend;
    std::unique_ptr<Interface> _cpu;
  };

  struct Trainer final : Strategy<IvfTrainer> {
    using Strategy<IvfTrainer>::Strategy;

    IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t niter,
                      uint32_t seed) final {
      this->_backend.Step();
      auto clusters = this->_cpu->Train(rows, k, niter, seed);
      clusters.assigned = Mark(std::move(clusters.assigned));
      return clusters;
    }
  };

  struct Assigner final : Strategy<IvfAssigner> {
    using Strategy<IvfAssigner>::Strategy;

    AssignedCentroids Assign(
      std::span<float> rows,
      std::span<std::span<const float>> centroids_out) final {
      this->_backend.Step();
      auto assigned = this->_cpu->Assign(rows, centroids_out);
      assigned.ids = Mark(std::move(assigned.ids));
      return assigned;
    }
  };

  struct Encoder final : Strategy<IvfEncoder> {
    Encoder(FailingBackend& backend, std::unique_ptr<IvfEncoder> cpu,
            QuantizerWriter& qw)
      : Strategy<IvfEncoder>{backend, std::move(cpu)}, _qw{qw} {}

    ~Encoder() final {
      if (_qw.PendingLanes() != 0) {
        _qw.Restage(std::vector<float>(kRows * kDim).data());
      }
    }

    void Encode(duckdb::WriteStream& out, size_t first, size_t n) final {
      this->_backend.Step();
      this->_cpu->Encode(out, first, n);
    }

    void Finish(duckdb::WriteStream& out) final {
      this->_backend.Step();
      this->_cpu->Finish(out);
    }

   private:
    QuantizerWriter& _qw;
  };

  template<typename Strategy, typename Stage>
  std::unique_ptr<Strategy> MakeStrategy(const Stage& stage) {
    Step();
    return std::make_unique<Strategy>(*this, CpuIvfBuildBackend{}.Make(stage));
  }

  void Step() {
    const size_t step = _trace.steps++;
    if (step >= _working_steps && step - _working_steps < _failures) {
      throw Exception{"injected failure"};
    }
  }

  size_t _working_steps;
  size_t _failures;
  Trace& _trace;
};

struct Built {
  std::vector<IvfClusters> nodes;
  std::vector<AssignedCentroids> chunks;
  std::vector<float> file;
};

Built Build(std::unique_ptr<IvfBuildBackend> backend,
            std::span<const float> rows) {
  Built built;
  IvfBuildCoordinator coordinator{std::move(backend)};
  auto trainer = coordinator.MakeTrainer(kTrain);
  size_t off = 0;
  for (const size_t n : kNodes) {
    built.nodes.push_back(trainer->Train(rows.subspan(off * kDim, n * kDim),
                                         kClusters, /*niter=*/5, /*seed=*/11));
    off += n;
  }
  trainer.reset();

  const auto tree = CentroidsBuilder::CreateFromSample(
    *CpuIvfBuildBackend{}.Make(kTrain), {rows.begin(), rows.end()}, kDim,
    VectorMetric::InnerProduct, {.posting_size = 50, .max_fanout = 10});
  EXPECT_GT(tree.Nodes().size(), 1);
  auto assigner = coordinator.MakeAssigner({
    .metric = VectorMetric::InnerProduct,
    .d = kDim,
    .tree = &tree,
    .max_rows = kRows,
    .buffer = {},
  });
  off = 0;
  for (const size_t n : kChunks) {
    const auto chunk = rows.subspan(off * kDim, n * kDim);
    std::vector<float> batch{chunk.begin(), chunk.end()};
    built.chunks.push_back(assigner->Assign(batch, {}));
    off += n;
  }
  assigner.reset();

  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  auto qw = MakeQuantizerWriter(none, kDim, VectorMetric::InnerProduct);
  qw->Train(rows.data(), kRows);
  HostRows payload{rows};
  std::vector<uint32_t> order(kRows);
  std::iota(order.begin(), order.end(), 0);
  const auto encoder = coordinator.MakeEncoder({
    .d = kDim,
    .qw = qw.get(),
    .rows = &payload,
    .assign_order = order,
  });
  duckdb::MemoryStream file;
  off = 0;
  for (const size_t n : kChunks) {
    encoder->Encode(file, off, n);
    off += n;
  }
  encoder->Finish(file);
  built.file.resize(file.GetPosition() / sizeof(float));
  std::memcpy(built.file.data(), file.GetData(), file.GetPosition());
  return built;
}

void ExpectBuilt(const Built& got, const Built& cpu, size_t cpu_begin,
                 size_t cpu_end) {
  const auto want = [&]<typename Id>(size_t step, const std::vector<Id>& ids) {
    return step < cpu_begin || step >= cpu_end ? Mark(ids) : ids;
  };
  for (size_t i = 0; i < kNodes.size(); ++i) {
    EXPECT_EQ(got.nodes[i].centroids, cpu.nodes[i].centroids);
    EXPECT_EQ(got.nodes[i].assigned,
              want(kFirstTrain + i, cpu.nodes[i].assigned));
  }
  for (size_t i = 0; i < kChunks.size(); ++i) {
    EXPECT_EQ(got.chunks[i].ids, want(kFirstAssign + i, cpu.chunks[i].ids));
    EXPECT_EQ(got.chunks[i].perm, cpu.chunks[i].perm);
  }
  ASSERT_EQ(got.file.size(), cpu.file.size());
  for (size_t i = 0; i < cpu.file.size(); ++i) {
    ASSERT_NEAR(got.file[i], cpu.file[i],
                1e-5f * (1.f + std::fabs(cpu.file[i])))
      << "float " << i;
  }
}

}  // namespace

TEST(ivf_build_coordinator_test, repeats_only_the_failed_step_on_the_cpu) {
  const auto rows = MakeRows(kRows, 1);
  const auto cpu = Build(std::make_unique<CpuIvfBuildBackend>(), rows);
  ASSERT_FALSE(cpu.file.empty());
  for (size_t working_steps = 0; working_steps <= kSteps; ++working_steps) {
    SCOPED_TRACE(working_steps);
    Trace trace;
    const auto got =
      Build(std::make_unique<FailingBackend<IvfBackendException>>(working_steps,
                                                                  trace),
            rows);
    ExpectBuilt(got, cpu, working_steps, kSteps);
    EXPECT_EQ(trace.steps, std::min(working_steps + 1, kSteps));
    EXPECT_EQ(trace.max_strategies, working_steps == 0 ? 0 : 1);
    EXPECT_TRUE(trace.destroyed);
  }
}

TEST(ivf_build_coordinator_test,
     returns_to_the_backend_in_the_stage_after_running_out_of_memory) {
  const auto rows = MakeRows(kRows, 5);
  const auto cpu = Build(std::make_unique<CpuIvfBuildBackend>(), rows);
  size_t failed = 0;
  for (const size_t stage_end : {kFirstAssign - 1, kFirstEncode - 1, kSteps}) {
    for (; failed < stage_end; ++failed) {
      SCOPED_TRACE(failed);
      Trace trace;
      const auto got = Build(
        std::make_unique<FailingBackend<OutOfMemory>>(failed, trace), rows);
      ExpectBuilt(got, cpu, failed, stage_end);
      EXPECT_EQ(trace.steps, failed + 1 + kSteps - stage_end);
      EXPECT_EQ(trace.max_strategies, 1);
    }
  }
}

TEST(ivf_build_coordinator_test,
     tries_the_backend_once_per_stage_while_memory_is_short) {
  const auto rows = MakeRows(kRows, 6);
  const auto cpu = Build(std::make_unique<CpuIvfBuildBackend>(), rows);
  Trace trace;
  const auto got = Build(std::make_unique<FailingBackend<OutOfMemory>>(
                           /*working_steps=*/0, trace, /*failures=*/kSteps),
                         rows);
  ExpectBuilt(got, cpu, 0, kSteps);
  EXPECT_EQ(trace.steps, 3);
}

TEST(ivf_build_coordinator_test, frees_the_failed_backend_at_once) {
  const auto rows = MakeRows(kRows, 2);
  Trace trace;
  IvfBuildCoordinator coordinator{
    std::make_unique<FailingBackend<IvfBackendException>>(kFirstTrain, trace)};
  const auto trainer = coordinator.MakeTrainer(kTrain);
  EXPECT_FALSE(trace.destroyed);
  trainer->Train(rows, kClusters, /*niter=*/5, /*seed=*/11);
  EXPECT_TRUE(trace.destroyed);
}

TEST(ivf_build_coordinator_test, frees_the_encoder_when_its_field_ends) {
  constexpr size_t kBatch = 1024;
  const auto rows = MakeRows(kBatch + 1, 5);
  const AnnInfo::Quantizer none{.kind = VectorQuantization::None};
  std::vector<uint32_t> order(kBatch + 1);
  std::iota(order.begin(), order.end(), 0);
  for (const size_t pending : {size_t{0}, size_t{1}}) {
    SCOPED_TRACE(pending);
    auto qw = MakeQuantizerWriter(none, kDim, VectorMetric::InnerProduct);
    qw->Train(rows.data(), kBatch);
    Trace trace;
    IvfBuildCoordinator coordinator{
      std::make_unique<FailingBackend<IvfBackendException>>(kSteps, trace)};
    auto payload = std::make_unique<HostRows>(rows);
    auto encoder = coordinator.MakeEncoder({
      .d = kDim,
      .qw = qw.get(),
      .rows = payload.get(),
      .assign_order = std::span{order}.first(kBatch + pending),
    });
    duckdb::MemoryStream file;
    encoder->Encode(file, 0, kBatch + pending);
    ASSERT_EQ(qw->PendingLanes(), pending);
    ASSERT_EQ(trace.strategies, 1);

    const IvfTermReader field{std::move(payload),
                              std::move(encoder),
                              /*postings_id=*/1,
                              /*cluster_docs=*/{},
                              /*cluster_offsets=*/{},
                              qw.get(),
                              kDim,
                              /*cluster_centroids=*/nullptr};
    const tests::IndexDir dir{TestEnv::MemoryRoot()};
    PostingsWriter postings;
    postings.Prepare({.tracker = dir.Tracker("segment"), .doc_count = 1});
    postings.SetTermPayloadWriter(field.PayloadWriter());
    postings.BeginField(field.properties());
    postings.EndField();
    EXPECT_EQ(trace.strategies, 0);
    postings.End();
  }
}

TEST(ivf_build_coordinator_test,
     leaves_the_backend_alone_until_the_first_call) {
  const auto rows = MakeRows(kRows, 4);
  Trace trace;
  IvfBuildCoordinator coordinator{
    std::make_unique<FailingBackend<IvfBackendException>>(kSteps, trace)};
  const auto trainer = coordinator.MakeTrainer(kTrain);
  EXPECT_EQ(trace.steps, 0);
  trainer->Train(rows, kClusters, /*niter=*/5, /*seed=*/11);
  EXPECT_EQ(trace.steps, 2);
}

TEST(ivf_build_coordinator_test, passes_other_exceptions_on) {
  const auto rows = MakeRows(kRows, 3);
  for (size_t working_steps = 0; working_steps < kSteps; ++working_steps) {
    SCOPED_TRACE(working_steps);
    Trace trace;
    EXPECT_THROW(Build(std::make_unique<FailingBackend<std::runtime_error>>(
                         working_steps, trace),
                       rows),
                 std::runtime_error);
    EXPECT_EQ(trace.steps, working_steps + 1);
    EXPECT_TRUE(trace.destroyed);
  }
}
