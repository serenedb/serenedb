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

#include "server/execution/join/cross_product.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/join/join.hpp"

namespace duckdb {

PhysicalCrossProduct::PhysicalCrossProduct(PhysicalPlan& physical_plan,
                                           std::vector<LogicalType> types,
                                           PhysicalOperator& left,
                                           PhysicalOperator& right,
                                           OrderPreservationType order,
                                           idx_t estimated_cardinality)
  : CachingPhysicalOperator(physical_plan, PhysicalOperatorType::CROSS_PRODUCT,
                            std::move(types), estimated_cardinality),
    order(order) {
  children.push_back(left);
  children.push_back(right);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class CrossProductGlobalState : public GlobalSinkState {
 public:
  explicit CrossProductGlobalState(ClientContext& context,
                                   const PhysicalCrossProduct& op)
    : rhs_materialized(context, op.children[1].get().GetTypes()) {
    ResetState(context);
  }

 private:
  void ResetState(ClientContext& context) {
    rhs_materialized.ResetForReuse();
    rhs_materialized.InitializeAppend(append_state);
    GlobalSinkState::Reset(context);
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override { ResetState(context); }

  ColumnDataCollection rhs_materialized;
  ColumnDataAppendState append_state;
  absl::Mutex rhs_lock;
};

class CrossProductLocalSinkState : public LocalSinkState {
 public:
  bool SupportsReuse() const override { return true; }
};

std::unique_ptr<GlobalSinkState> PhysicalCrossProduct::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<CrossProductGlobalState>(context, *this);
}

std::unique_ptr<LocalSinkState> PhysicalCrossProduct::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<CrossProductLocalSinkState>();
}

SinkResultType PhysicalCrossProduct::Sink(ExecutionContext& context,
                                          DataChunk& chunk,
                                          OperatorSinkInput& input) const {
  auto& sink = downCast<CrossProductGlobalState>(input.global_state);
  absl::MutexLock client_guard(sink.rhs_lock);
  sink.rhs_materialized.Append(sink.append_state, chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
CrossProductExecutor::CrossProductExecutor(ColumnDataCollection& rhs)
  : rhs(rhs) {
  rhs.InitializeScanChunk(scan_chunk);
  Reset();
}

void CrossProductExecutor::Reset(const DataChunk& input, DataChunk& output) {
  initialized = true;
  finished = false;
  scan_input_chunk = false;
  rhs.InitializeScan(scan_state);
  position_in_chunk = 0;
  scan_chunk.Reset();
}

void CrossProductExecutor::Reset() {
  initialized = false;
  finished = false;
  scan_input_chunk = false;
  position_in_chunk = 0;
  scan_state = ColumnDataScanState();
  scan_chunk.Reset();
}

bool CrossProductExecutor::NextValue(const DataChunk& input,
                                     DataChunk& output) {
  if (!initialized) {
    // not initialized yet: initialize the scan
    Reset(input, output);
  }
  position_in_chunk++;
  idx_t chunk_size = scan_input_chunk ? input.size() : scan_chunk.size();
  if (position_in_chunk < chunk_size) {
    return true;
  }
  // fetch the next chunk
  rhs.Scan(scan_state, scan_chunk);
  position_in_chunk = 0;
  if (scan_chunk.size() == 0) {
    return false;
  }
  // the way the cross product works is that we keep one chunk constantly
  // referenced while iterating over the other chunk one value at a time the
  // second one is the chunk we are "scanning"

  // for the engine, it is better if we emit larger chunks
  // hence the chunk that we keep constantly referenced should be the larger of
  // the two
  scan_input_chunk = input.size() < scan_chunk.size();
  return true;
}

OperatorResultType CrossProductExecutor::Execute(const DataChunk& input,
                                                 DataChunk& output) {
  if (rhs.Count() == 0) {
    // no RHS: empty result
    return OperatorResultType::FINISHED;
  }
  if (!NextValue(input, output)) {
    // ran out of entries on the RHS
    // reset the RHS and move to the next chunk on the LHS
    initialized = false;
    return OperatorResultType::NEED_MORE_INPUT;
  }

  // set up the constant chunk
  auto& constant_chunk = scan_input_chunk ? scan_chunk : input;
  auto col_count = constant_chunk.ColumnCount();
  auto col_offset = scan_input_chunk ? input.ColumnCount() : 0;
  // SetChildCardinality cannot resize a non-flat vector, and a reused output
  // chunk may still hold a stale DICTIONARY_VECTOR (e.g. a recursive-CTE dict
  // flush Reset cannot flatten), so reset to flat before resizing.
  for (auto& v : output.data) {
    auto vtype = v.GetVectorType();
    if (vtype != VectorType::FLAT_VECTOR &&
        vtype != VectorType::CONSTANT_VECTOR) {
      v.Initialize();
    }
  }
  output.SetChildCardinality(constant_chunk.size());
  for (idx_t i = 0; i < col_count; i++) {
    output.data[col_offset + i].Reference(constant_chunk.data[i]);
  }

  // for the chunk that we are scanning, scan a single value from that chunk
  auto& scan = scan_input_chunk ? input : scan_chunk;
  col_count = scan.ColumnCount();
  col_offset = scan_input_chunk ? 0 : input.ColumnCount();
  for (idx_t i = 0; i < col_count; i++) {
    ConstantVector::Reference(output.data[col_offset + i],
                              count_t(output.size()), scan.data[i],
                              position_in_chunk, scan.size());
  }
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

class CrossProductOperatorState : public CachingOperatorState {
 public:
  explicit CrossProductOperatorState(ColumnDataCollection& rhs)
    : executor(rhs) {}

  CrossProductExecutor executor;

  bool SupportsReuse() const override { return true; }

  void Reset() override {
    ResetCachingState();
    executor.Reset();
  }
};

std::unique_ptr<OperatorState> PhysicalCrossProduct::GetOperatorState(
  ExecutionContext& context) const {
  auto& sink = downCast<CrossProductGlobalState>(*sink_state);
  return std::make_unique<CrossProductOperatorState>(sink.rhs_materialized);
}

OperatorResultType PhysicalCrossProduct::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state_p) const {
  auto& state = downCast<CrossProductOperatorState>(state_p);
  return state.executor.Execute(input, chunk);
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalCrossProduct::BuildPipelines(Pipeline& current,
                                          MetaPipeline& meta_pipeline) {
  PhysicalJoin::BuildJoinPipelines(current, meta_pipeline, *this);
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalCrossProduct::GetSources() const {
  return children[0].get().GetSources();
}

}  // namespace duckdb
