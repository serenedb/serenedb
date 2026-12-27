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
#include <cmath>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/debug_progress_verification.hpp>
#include <iresearch/execution/executor.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/execution/progress_data.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/parallel/pipeline.hpp>
#include <iresearch/parallel/progress_verifier.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

constexpr double kInvalid = std::numeric_limits<double>::quiet_NaN();

struct SamplesTaken : duckdb::GlobalSourceState {
  size_t count = 0;
};

class SampledSource final : public duckdb::PhysicalOperator {
 public:
  SampledSource(duckdb::PhysicalPlan& plan, std::vector<double> percentages)
    : PhysicalOperator{plan,
                       duckdb::PhysicalOperatorType::DUMMY_SCAN,
                       {duckdb::LogicalType::BIGINT},
                       1},
      _percentages{std::move(percentages)} {}

  bool IsSource() const final { return true; }

  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext&, const duckdb::OperatorPartitionInfo&) const final {
    return std::make_unique<SamplesTaken>();
  }

  duckdb::ProgressData GetProgress(
    duckdb::ClientContext&, duckdb::GlobalSourceState& state) const final {
    auto& taken = duckdb::downCast<SamplesTaken>(state);
    const auto percentage =
      _percentages[std::min(taken.count++, _percentages.size() - 1)];
    duckdb::ProgressData progress;
    progress.done = percentage;
    progress.total = 100;
    progress.invalid = std::isnan(percentage);
    return progress;
  }

 private:
  const std::vector<double> _percentages;
};

std::string ErrorOf(const std::vector<double>& percentages) {
  duckdb::Connection connection;
  auto& context = *connection.context;
  duckdb::PhysicalPlan plan{duckdb::Allocator::DefaultAllocator()};
  SampledSource source{plan, percentages};
  duckdb::Executor executor{context};
  const auto pipeline = std::make_shared<duckdb::Pipeline>(executor);
  duckdb::PipelineBuildState state;
  state.SetPipelineSource(*pipeline, source);
  pipeline->Reset();
  duckdb::ProgressVerifier verifier{
    context, duckdb::DebugProgressVerification::ERROR, "UNSUPPORTED_SOURCE"};
  for (size_t i = 1; i < percentages.size(); ++i) {
    verifier.OnSourceChunk(*pipeline, 1);
  }
  return verifier.Finalize({&pipeline, 1});
}

TEST(ProgressVerifierTest, ProgressThatFallsBackFailsTheQuery) {
  EXPECT_EQ(ErrorOf({10, 60, 60, 100}), "");
  EXPECT_EQ(ErrorOf({10, 60, 40, 100}),
            "Progress verification failed:\n"
            "- NON_MONOTONIC [DUMMY_SCAN] in pipeline DUMMY_SCAN -> NONE: "
            "source progress decreased from 60.0% to 40.0% at sample 3\n"
            "Ignore with SET sdb_faults = "
            "'verify_progress_ignore=NON_MONOTONIC:DUMMY_SCAN'");
  EXPECT_EQ(ErrorOf({10, 60, kInvalid, 40, 100}),
            "Progress verification failed:\n"
            "- NON_MONOTONIC [DUMMY_SCAN] in pipeline DUMMY_SCAN -> NONE: "
            "source progress decreased from 60.0% to 40.0% at sample 4\n"
            "Ignore with SET sdb_faults = "
            "'verify_progress_ignore=NON_MONOTONIC:DUMMY_SCAN'");
}

}  // namespace
