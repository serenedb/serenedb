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

#include "server/storage/maintenance/merge_executor.hpp"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/planner/operator/extension_operator.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/query_parameters.hpp"

namespace irs {
namespace {

struct MergeWorkGlobalState final : duckdb::GlobalSourceState {
  MergeWorkGlobalState(duckdb::ClientContext& context, MergePlan& plan)
    : run{context, plan, *this} {}

  duckdb::idx_t MaxThreads() final { return run.Threads(); }

  MergeRun run;
};

struct MergeWorkLocalState final : duckdb::LocalSourceState {
  MergeRun::Worker worker;
};

class PhysicalMergeWork final : public duckdb::PhysicalOperator {
 public:
  PhysicalMergeWork(duckdb::PhysicalPlan& physical_plan, MergePlan& plan)
    : duckdb::PhysicalOperator{physical_plan,
                               duckdb::PhysicalOperatorType::EXTENSION,
                               {duckdb::LogicalType::BIGINT},
                               0},
      _plan{plan} {}

  bool IsSource() const final { return true; }
  bool ParallelSource() const final { return true; }
  duckdb::OrderPreservationType SourceOrder() const final {
    return duckdb::OrderPreservationType::NO_ORDER;
  }

  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final {
    return std::make_unique<MergeWorkGlobalState>(context, _plan);
  }

  std::unique_ptr<duckdb::LocalSourceState> GetLocalSourceState(
    duckdb::ExecutionContext&, duckdb::GlobalSourceState&) const final {
    return std::make_unique<MergeWorkLocalState>();
  }

  std::string GetName() const final { return "MERGE_WORK"; }

 protected:
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext&, duckdb::DataChunk&,
    duckdb::OperatorSourceInput& input) const final {
    return utils::downCast<MergeWorkGlobalState>(input.global_state)
      .run.Step(utils::downCast<MergeWorkLocalState>(input.local_state).worker,
                input.interrupt_state);
  }

 private:
  MergePlan& _plan;
};

class LogicalMergeWork final : public duckdb::LogicalExtensionOperator {
 public:
  explicit LogicalMergeWork(MergePlan& plan) noexcept : _plan{plan} {}

  void ResolveTypes() final { types = {duckdb::LogicalType::BIGINT}; }

  std::vector<duckdb::ColumnBinding> GetColumnBindings() final {
    return GenerateColumnBindings(duckdb::TableIndex{0}, 1);
  }

  std::vector<duckdb::TableIndex> GetTableIndex() const final {
    return {duckdb::TableIndex{0}};
  }

  std::string GetName() const final { return "MERGE_WORK"; }

  bool RequireOptimizer() const final { return false; }

  bool SupportSerialization() const final { return false; }

  duckdb::PhysicalOperator& CreatePlan(
    duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner) final {
    return planner.Make<PhysicalMergeWork>(_plan);
  }

 private:
  MergePlan& _plan;
};

std::unique_ptr<duckdb::QueryResult> SubmitMerge(duckdb::ClientContext& context,
                                                 MergePlan& plan) {
  auto root = std::make_unique<LogicalMergeWork>(plan);
  root->ResolveOperatorTypes();
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  return sdb::ConnectionContext::Get(context).Submit(
    std::make_unique<duckdb::LogicalPlanStatement>(std::move(root)),
    parameters);
}

}  // namespace

MergeStatement::MergeStatement(duckdb::ClientContext& context, MergePlan& plan)
  : _result{SubmitMerge(context, plan)} {}

void MergeStatement::OnFinished(std::function<void()> callback) {
  _result->OnFinished(std::move(callback));
}

void MergeStatement::Finish() {
  _result->Complete();
  if (_result->HasError()) {
    _result->ThrowError();
  }
}

RunningMerge::RunningMerge(duckdb::ClientContext& context,
                           std::shared_ptr<const SegmentDirectory> directory,
                           uint64_t id, MergeDocMap& doc_map,
                           const SegmentWriterOptions& options,
                           const MergeProgress& progress, bool presorted,
                           MergeProgress makes_way)
  : _merge{std::move(directory), id, doc_map, options, progress, presorted,
           std::move(makes_way)},
    _threads{MergeThreads(context, _merge.Plan())},
    _statement{context, _merge.Plan()} {}

RunningMerge::~RunningMerge() { _merge.Plan().Abort(); }

void RunningMerge::OnFinished(std::function<void()> callback) {
  _statement.OnFinished(std::move(callback));
}

MergeStatus RunningMerge::Status() const noexcept {
  const auto& plan = _merge.Plan();
  const auto parts = plan.Parts().Counts();
  const auto& memory = plan.Memory();
  // Relaxed loads of two counters: the peak may read stale after the
  // usage it follows, so clamp to keep memory <= peak.
  const auto used = memory.Used();
  return {
    .parts_done = parts.done,
    .parts_planned = parts.planned,
    .memory = used,
    .peak_memory = std::max(memory.Peak(), used),
  };
}

std::optional<WrittenSegment> RunningMerge::Finish() {
  _statement.Finish();
  return _merge.Finish();
}

std::unique_ptr<RunningMerge> StartMerge(duckdb::ClientContext& context,
                                         MergeWriter& writer, uint64_t id,
                                         const MergeProgress& progress,
                                         const Workers* workers, bool presorted,
                                         MergeProgress makes_way) {
  return std::make_unique<RunningMerge>(
    context, writer.Directory(), id, writer.Inputs(), writer.Options(workers),
    progress, presorted, std::move(makes_way));
}

}  // namespace irs
