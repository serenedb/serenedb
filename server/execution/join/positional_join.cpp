////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/join/positional_join.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "server/execution/join/join.hpp"
#include "server/execution/scan/positional_rows.hpp"

namespace duckdb {

PhysicalPositionalJoin::PhysicalPositionalJoin(PhysicalPlan& physical_plan,
                                               std::vector<LogicalType> types,
                                               PhysicalOperator& left,
                                               PhysicalOperator& right,
                                               idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::POSITIONAL_JOIN,
                     std::move(types), estimated_cardinality) {
  children.push_back(left);
  children.push_back(right);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class PositionalJoinGlobalState : public GlobalSinkState {
 public:
  explicit PositionalJoinGlobalState(ClientContext& context,
                                     const PhysicalPositionalJoin& op)
    : rhs(context, op.children[1].get().GetTypes()) {
    rhs.InitializeAppend(append_state);
  }

  bool initialized = false;
  ColumnDataCollection rhs;
  ColumnDataAppendState append_state;
  absl::Mutex rhs_lock;
  ColumnDataScanState scan_state;
  PositionalRows rows;
  std::atomic<idx_t> rows_scanned{0};

  void InitializeScan();
  idx_t Refill();
  void Give(DataChunk& output, idx_t count, idx_t col_offset);
  void Execute(DataChunk& input, DataChunk& output);
  void GetData(DataChunk& output);
};

std::unique_ptr<GlobalSinkState> PhysicalPositionalJoin::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<PositionalJoinGlobalState>(context, *this);
}

SinkResultType PhysicalPositionalJoin::Sink(ExecutionContext& context,
                                            DataChunk& chunk,
                                            OperatorSinkInput& input) const {
  auto& sink = downCast<PositionalJoinGlobalState>(input.global_state);
  absl::MutexLock client_guard(sink.rhs_lock);
  sink.rhs.Append(sink.append_state, chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
void PositionalJoinGlobalState::InitializeScan() {
  if (!initialized) {
    // not initialized yet: initialize the scan
    initialized = true;
    rhs.InitializeScanChunk(rows.source);
    rhs.InitializeScan(scan_state);
  }
}

idx_t PositionalJoinGlobalState::Refill() {
  InitializeScan();
  return rows.Refill([&](DataChunk& source) { rhs.Scan(scan_state, source); });
}

void PositionalJoinGlobalState::Give(DataChunk& output, idx_t count,
                                     idx_t col_offset) {
  rows.Give(output, count, col_offset,
            [&](DataChunk& source) { rhs.Scan(scan_state, source); });
  output.SetChildCardinality(count);
  const auto scanned = rows_scanned.load(std::memory_order_relaxed);
  rows_scanned.store(scanned + std::min(count, rhs.Count() - scanned),
                     std::memory_order_relaxed);
}

void PositionalJoinGlobalState::Execute(DataChunk& input, DataChunk& output) {
  absl::MutexLock client_guard(rhs_lock);

  // Reference the input and assume it will be full
  const auto col_offset = input.ColumnCount();
  for (idx_t i = 0; i < col_offset; ++i) {
    output.data[i].Reference(input.data[i]);
  }

  // Copy or reference the RHS columns
  Refill();
  Give(output, input.size(), col_offset);
}

OperatorResultType PhysicalPositionalJoin::Execute(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state_p) const {
  auto& sink = downCast<PositionalJoinGlobalState>(*sink_state);
  sink.Execute(input, chunk);
  return OperatorResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
void PositionalJoinGlobalState::GetData(DataChunk& output) {
  absl::MutexLock client_guard(rhs_lock);

  const auto available = Refill();
  // LHS exhausted
  if (!available) {
    // RHS exhausted too, so we are done
    return;
  }

  // LHS is all NULL
  const auto col_offset = output.ColumnCount() - rows.source.ColumnCount();
  const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, available);
  for (idx_t i = 0; i < col_offset; ++i) {
    auto& vec = output.data[i];
    ConstantVector::SetNull(vec, count_t(count));
  }

  // RHS still has data, so copy it
  Give(output, count, col_offset);
}

SourceResultType PhysicalPositionalJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& result,
  OperatorSourceInput& input) const {
  auto& sink = downCast<PositionalJoinGlobalState>(*sink_state);
  sink.GetData(result);

  return result.size() == 0 ? SourceResultType::FINISHED
                            : SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalPositionalJoin::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& sink = downCast<PositionalJoinGlobalState>(*sink_state);
  return ProgressData::Of(sink.rows_scanned.load(std::memory_order_relaxed),
                          sink.rhs.Count());
}

void PhysicalPositionalJoin::SourceFinished(ClientContext& context,
                                            GlobalSourceState& gstate) const {
  auto& sink = downCast<PositionalJoinGlobalState>(*sink_state);
  sink.rows_scanned.store(sink.rhs.Count(), std::memory_order_relaxed);
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalPositionalJoin::BuildPipelines(Pipeline& current,
                                            MetaPipeline& meta_pipeline) {
  PhysicalJoin::BuildJoinPipelines(current, meta_pipeline, *this);
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalPositionalJoin::GetSources() const {
  auto result = children[0].get().GetSources();
  if (IsSource()) {
    result.emplace_back(*this);
  }
  return result;
}

}  // namespace duckdb
