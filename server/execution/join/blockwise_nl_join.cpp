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

#include "server/execution/join/blockwise_nl_join.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/execution/join/cross_product.hpp"
#include "server/execution/join/outer_join_marker.hpp"

namespace duckdb {

PhysicalBlockwiseNLJoin::PhysicalBlockwiseNLJoin(
  PhysicalPlan& physical_plan, LogicalOperator& op, PhysicalOperator& left,
  PhysicalOperator& right, std::unique_ptr<Expression> condition,
  JoinType join_type, idx_t estimated_cardinality)
  : PhysicalJoin(physical_plan, op, PhysicalOperatorType::BLOCKWISE_NL_JOIN,
                 join_type, estimated_cardinality),
    condition(std::move(condition)) {
  children.push_back(left);
  children.push_back(right);
  // MARK and SINGLE joins not handled
  D_ASSERT(join_type != JoinType::MARK);
  if (join_type == JoinType::SINGLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unimplemented type ", magic_enum::enum_name(join_type),
              " for blockwise nested loop join!"));
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class BlockwiseNLJoinLocalState : public LocalSinkState {
 public:
  BlockwiseNLJoinLocalState() {}

  bool SupportsReuse() const override { return true; }
};

class BlockwiseNLJoinGlobalState : public GlobalSinkState {
 public:
  explicit BlockwiseNLJoinGlobalState(ClientContext& context,
                                      const PhysicalBlockwiseNLJoin& op)
    : right_chunks(context, op.children[1].get().GetTypes()),
      right_outer(PropagatesBuildSide(op.join_type)) {}

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    right_chunks.ResetForReuse();
    right_outer.Reset();
    GlobalSinkState::Reset(context);
  }

  absl::Mutex lock;
  ColumnDataCollection right_chunks;
  OuterJoinMarker right_outer;
};

std::unique_ptr<GlobalSinkState> PhysicalBlockwiseNLJoin::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<BlockwiseNLJoinGlobalState>(context, *this);
}

std::unique_ptr<LocalSinkState> PhysicalBlockwiseNLJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<BlockwiseNLJoinLocalState>();
}

SinkResultType PhysicalBlockwiseNLJoin::Sink(ExecutionContext& context,
                                             DataChunk& chunk,
                                             OperatorSinkInput& input) const {
  auto& gstate = downCast<BlockwiseNLJoinGlobalState>(input.global_state);
  absl::MutexLock nl_lock(gstate.lock);
  gstate.right_chunks.Append(chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalBlockwiseNLJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<BlockwiseNLJoinGlobalState>(input.global_state);
  gstate.right_outer.Initialize(gstate.right_chunks.Count());

  if (gstate.right_chunks.Count() == 0 && EmptyResultIfRHSIsEmpty()) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
class BlockwiseNLJoinState : public CachingOperatorState {
 public:
  explicit BlockwiseNLJoinState(ExecutionContext& context,
                                ColumnDataCollection& rhs,
                                const PhysicalBlockwiseNLJoin& op)
    : op(op),
      cross_product(rhs),
      left_outer(IsLeftOuterJoin(op.join_type)),
      match_sel(STANDARD_VECTOR_SIZE),
      executor(context.client, *op.condition) {
    left_outer.Initialize(STANDARD_VECTOR_SIZE);
    ResetMatches();
  }

  const PhysicalBlockwiseNLJoin& op;
  CrossProductExecutor cross_product;
  OuterJoinMarker left_outer;
  SelectionVector match_sel;
  ExpressionExecutor executor;
  DataChunk intermediate_chunk;
  bool found_match[STANDARD_VECTOR_SIZE];

  void ResetMatches() {
    if (op.join_type != JoinType::SEMI && op.join_type != JoinType::ANTI) {
      return;
    }
    for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
      found_match[i] = false;
    }
  }

  bool SupportsReuse() const override { return true; }

  void Reset() override {
    ResetCachingState();
    cross_product.Reset();
    left_outer.Reset();
    intermediate_chunk.Reset();
    ResetMatches();
  }
};

std::unique_ptr<OperatorState> PhysicalBlockwiseNLJoin::GetOperatorState(
  ExecutionContext& context) const {
  auto& gstate = downCast<BlockwiseNLJoinGlobalState>(*sink_state);
  auto result =
    std::make_unique<BlockwiseNLJoinState>(context, gstate.right_chunks, *this);
  if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
    std::vector<LogicalType> intermediate_types;
    for (auto& type : children[0].get().GetTypes()) {
      intermediate_types.emplace_back(type);
    }
    for (auto& type : children[1].get().GetTypes()) {
      intermediate_types.emplace_back(type);
    }
    result->intermediate_chunk.Initialize(Allocator::DefaultAllocator(),
                                          intermediate_types);
  }
  if (join_type == JoinType::RIGHT_ANTI || join_type == JoinType::RIGHT_SEMI) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "physical blockwise RIGHT_SEMI/RIGHT_ANTI join not yet implemented"));
  }
  return std::move(result);
}

OperatorResultType PhysicalBlockwiseNLJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate_p, OperatorState& state_p) const {
  D_ASSERT(input.size() > 0);
  auto& state = downCast<BlockwiseNLJoinState>(state_p);
  auto& gstate = downCast<BlockwiseNLJoinGlobalState>(*sink_state);

  if (gstate.right_chunks.Count() == 0) {
    // empty RHS
    if (!EmptyResultIfRHSIsEmpty()) {
      PhysicalComparisonJoin::ConstructEmptyJoinResult(join_type, false, input,
                                                       chunk);
      return OperatorResultType::NEED_MORE_INPUT;
    } else {
      return OperatorResultType::FINISHED;
    }
  }

  DataChunk* intermediate_chunk = &chunk;
  if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
    intermediate_chunk = &state.intermediate_chunk;
    intermediate_chunk->Reset();
  }

  // now perform the actual join
  // we perform a cross product, then execute the expression directly on the
  // cross product result
  idx_t result_count = 0;

  auto result = state.cross_product.Execute(input, *intermediate_chunk);
  if (result == OperatorResultType::NEED_MORE_INPUT) {
    // exhausted input, have to pull new LHS chunk
    if (state.left_outer.Enabled()) {
      // left join: before we move to the next chunk, see if we need to output
      // any vectors that didn't have a match found
      state.left_outer.ConstructLeftJoinResult(input, *intermediate_chunk);
      state.left_outer.Reset();
    }

    if (join_type == JoinType::SEMI) {
      PhysicalJoin::ConstructSemiJoinResult(input, chunk, state.found_match);
    }
    if (join_type == JoinType::ANTI) {
      PhysicalJoin::ConstructAntiJoinResult(input, chunk, state.found_match);
    }
    state.ResetMatches();

    return OperatorResultType::NEED_MORE_INPUT;
  }

  // now perform the computation
  result_count =
    state.executor.SelectExpression(*intermediate_chunk, state.match_sel);

  // handle anti and semi joins with different logic
  if (result_count > 0) {
    // found a match!
    // handle anti semi join conditions first
    if (join_type == JoinType::ANTI || join_type == JoinType::SEMI) {
      if (state.cross_product.ScanLHS()) {
        state.found_match[state.cross_product.PositionInChunk()] = true;
      } else {
        for (idx_t i = 0; i < result_count; i++) {
          state.found_match[state.match_sel.get_index(i)] = true;
        }
      }
      intermediate_chunk->Reset();
      // trick the loop to continue as semi and anti joins will never produce
      // more output than the LHS cardinality
      result_count = 0;
    } else {
      // check if the cross product is scanning the LHS or the RHS in its
      // entirety
      if (!state.cross_product.ScanLHS()) {
        // set the match flags in the LHS
        state.left_outer.SetMatches(state.match_sel, result_count);
        // set the match flag in the RHS
        gstate.right_outer.SetMatch(state.cross_product.ScanPosition() +
                                    state.cross_product.PositionInChunk());
      } else {
        // set the match flag in the LHS
        state.left_outer.SetMatch(state.cross_product.PositionInChunk());
        // set the match flags in the RHS
        gstate.right_outer.SetMatches(state.match_sel, result_count,
                                      state.cross_product.ScanPosition());
      }
      intermediate_chunk->Slice(state.match_sel, result_count);
    }
  } else {
    // no result: reset the chunk
    intermediate_chunk->Reset();
  }

  return OperatorResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<std::string>
PhysicalBlockwiseNLJoin::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(join_type);
  result["Condition"] = condition->GetName().GetIdentifierName();
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class BlockwiseNLJoinGlobalScanState : public GlobalSourceState {
 public:
  explicit BlockwiseNLJoinGlobalScanState(const PhysicalBlockwiseNLJoin& op)
    : op(op) {
    D_ASSERT(op.sink_state);
    auto& sink = downCast<BlockwiseNLJoinGlobalState>(*op.sink_state);
    sink.right_outer.InitializeScan(sink.right_chunks, scan_state);
  }

  const PhysicalBlockwiseNLJoin& op;
  OuterJoinGlobalScanState scan_state;

 public:
  idx_t MaxThreads() override {
    auto& sink = downCast<BlockwiseNLJoinGlobalState>(*op.sink_state);
    return sink.right_outer.MaxThreads();
  }
};

class BlockwiseNLJoinLocalScanState : public LocalSourceState {
 public:
  explicit BlockwiseNLJoinLocalScanState(
    const PhysicalBlockwiseNLJoin& op, BlockwiseNLJoinGlobalScanState& gstate) {
    D_ASSERT(op.sink_state);
    auto& sink = downCast<BlockwiseNLJoinGlobalState>(*op.sink_state);
    sink.right_outer.InitializeScan(gstate.scan_state, scan_state);
  }

  OuterJoinLocalScanState scan_state;
};

ProgressData PhysicalBlockwiseNLJoin::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  return downCast<BlockwiseNLJoinGlobalScanState>(gstate)
    .scan_state.GetProgress();
}

std::unique_ptr<GlobalSourceState>
PhysicalBlockwiseNLJoin::GetGlobalSourceState(ClientContext& context) const {
  return std::make_unique<BlockwiseNLJoinGlobalScanState>(*this);
}

std::unique_ptr<LocalSourceState> PhysicalBlockwiseNLJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<BlockwiseNLJoinLocalScanState>(
    *this, downCast<BlockwiseNLJoinGlobalScanState>(gstate));
}

SourceResultType PhysicalBlockwiseNLJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  D_ASSERT(PropagatesBuildSide(join_type));
  // check if we need to scan any unmatched tuples from the RHS for the
  // full/right outer join
  auto& sink = downCast<BlockwiseNLJoinGlobalState>(*sink_state);
  auto& gstate = downCast<BlockwiseNLJoinGlobalScanState>(input.global_state);
  auto& lstate = downCast<BlockwiseNLJoinLocalScanState>(input.local_state);

  // if the LHS is exhausted in a FULL/RIGHT OUTER JOIN, we scan chunks we still
  // need to output
  sink.right_outer.Scan(gstate.scan_state, lstate.scan_state, chunk);

  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

}  // namespace duckdb
