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

#include "server/execution/join/piecewise_merge_join.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <numeric>
#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/join/outer_join_marker.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/sort/key_vectors.hpp"
#include "server/execution/thread_context.hpp"

namespace duckdb {

PhysicalPiecewiseMergeJoin::PhysicalPiecewiseMergeJoin(
  PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
  PhysicalOperator& left, PhysicalOperator& right,
  std::vector<JoinCondition> cond, JoinType join_type,
  idx_t estimated_cardinality,
  std::unique_ptr<JoinFilterPushdownInfo> pushdown_info_p)
  : PhysicalRangeJoin(physical_plan, op,
                      PhysicalOperatorType::PIECEWISE_MERGE_JOIN, left, right,
                      std::move(cond), join_type, estimated_cardinality,
                      std::move(pushdown_info_p)) {
  for (auto& join_cond : conditions) {
    D_ASSERT(join_cond.GetLHS().GetReturnType() ==
             join_cond.GetRHS().GetReturnType());
    join_key_types.push_back(join_cond.GetLHS().GetReturnType());

    // Convert the conditions to sort orders
    auto left_expr = join_cond.GetLHS().Copy();
    auto right_expr = join_cond.GetRHS().Copy();
    switch (join_cond.GetComparisonType()) {
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        lhs_orders.emplace_back(OrderType::ASCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(left_expr));
        rhs_orders.emplace_back(OrderType::ASCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(right_expr));
        break;
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        lhs_orders.emplace_back(OrderType::DESCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(left_expr));
        rhs_orders.emplace_back(OrderType::DESCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(right_expr));
        break;
      case ExpressionType::COMPARE_NOTEQUAL:
      case ExpressionType::COMPARE_DISTINCT_FROM:
        // Allowed in multi-predicate joins, but can't be first/sort.
        D_ASSERT(!lhs_orders.empty());
        lhs_orders.emplace_back(OrderType::INVALID, OrderByNullType::NULLS_LAST,
                                std::move(left_expr));
        rhs_orders.emplace_back(OrderType::INVALID, OrderByNullType::NULLS_LAST,
                                std::move(right_expr));
        break;

      default:
        // COMPARE EQUAL not supported with merge join
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unimplemented join type for merge join"));
    }
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
struct FirstKey {
  explicit FirstKey(const BoundOrderByNode& order)
    : modifiers(order.type, order.null_order),
      is_encoded(irs::IsEncodedKey(order.expression->GetReturnType())),
      type(is_encoded ? LogicalType(LogicalType::BLOB)
                      : order.expression->GetReturnType()),
      key_modifiers(is_encoded ? OrderModifiers(OrderType::ASCENDING,
                                                OrderByNullType::NULLS_FIRST)
                               : modifiers),
      range(irs::KeyRange::Of(type, key_modifiers)) {
    range.has_null = false;
  }

  const OrderModifiers modifiers;
  const bool is_encoded;
  const LogicalType type;
  const OrderModifiers key_modifiers;
  irs::KeyRange range;
};

class MergeJoinLocalState;

class MergeJoinGlobalState : public GlobalSinkState {
 public:
  using GlobalSortedTable = PhysicalRangeJoin::GlobalSortedTable;

 public:
  MergeJoinGlobalState(ClientContext& client,
                       const PhysicalPiecewiseMergeJoin& op)
    : op(op) {
    const auto& rhs = op.children[1].get();
    table = std::make_unique<GlobalSortedTable>(
      client, std::span(op.rhs_orders).first(1), rhs.GetTypes(), op,
      rhs.estimated_cardinality);
    ResetState(client);
  }

  inline idx_t Count() const { return table->count; }

  void Sink(ExecutionContext& context, DataChunk& input,
            MergeJoinLocalState& lstate);

  //! Should we not bother pushing down filters?
  bool skip_filter_pushdown = false;
  const PhysicalPiecewiseMergeJoin& op;
  //! The sorted table
  std::unique_ptr<GlobalSortedTable> table;
  //! The global filter states to push down (if any)
  std::unique_ptr<JoinFilterGlobalState> global_filter_state;

 private:
  void ResetState(ClientContext& client) {
    table->ResetForReuse(client);
    if (op.filter_pushdown) {
      skip_filter_pushdown = op.filter_pushdown->probe_info.empty();
      global_filter_state = op.filter_pushdown->GetGlobalState(client, op);
    } else {
      skip_filter_pushdown = false;
      global_filter_state.reset();
    }
    GlobalSinkState::Reset(client);
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& client) override { ResetState(client); }
};

class MergeJoinLocalState : public LocalSinkState {
 public:
  using GlobalSortedTable = PhysicalRangeJoin::GlobalSortedTable;
  using LocalSortedTable = PhysicalRangeJoin::LocalSortedTable;

  MergeJoinLocalState(ExecutionContext& context, MergeJoinGlobalState& gstate,
                      const idx_t child)
    : table(context, *gstate.table, child) {
    ResetState(gstate);
  }

  //! The local sort state
  LocalSortedTable table;
  //! Local state for accumulating filter statistics
  std::unique_ptr<JoinFilterLocalState> local_filter_state;

 private:
  void ResetState(MergeJoinGlobalState& gstate) {
    auto& op = gstate.table->op;
    if (op.filter_pushdown) {
      local_filter_state =
        op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
    } else {
      local_filter_state.reset();
    }
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<MergeJoinGlobalState>(gstate_p);
    table.ResetForReuse(context);
    ResetState(gstate);
  }
};

std::unique_ptr<GlobalSinkState> PhysicalPiecewiseMergeJoin::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<MergeJoinGlobalState>(context, *this);
}

std::unique_ptr<LocalSinkState> PhysicalPiecewiseMergeJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  // We only sink the RHS
  auto& gstate = downCast<MergeJoinGlobalState>(*sink_state);
  return std::make_unique<MergeJoinLocalState>(context, gstate, 1U);
}

void MergeJoinGlobalState::Sink(ExecutionContext& context, DataChunk& input,
                                MergeJoinLocalState& lstate) {
  // Sink the data into the local sort state
  lstate.table.Sink(context, input);
}

SinkResultType PhysicalPiecewiseMergeJoin::Sink(
  ExecutionContext& context, DataChunk& chunk, OperatorSinkInput& input) const {
  auto& gstate = downCast<MergeJoinGlobalState>(input.global_state);
  auto& lstate = downCast<MergeJoinLocalState>(input.local_state);

  gstate.Sink(context, chunk, lstate);

  if (filter_pushdown && !gstate.skip_filter_pushdown) {
    filter_pushdown->Sink(lstate.table.join_keys.keys,
                          *lstate.local_filter_state);
  }

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalPiecewiseMergeJoin::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<MergeJoinGlobalState>(input.global_state);
  auto& lstate = downCast<MergeJoinLocalState>(input.local_state);
  gstate.table->Combine(context, lstate.table);
  auto& client_profiler = QueryProfiler::Get(context.client);

  context.thread.profiler.Flush(*this);
  client_profiler.Flush(context.thread.profiler);
  if (filter_pushdown && !gstate.skip_filter_pushdown) {
    filter_pushdown->Combine(*gstate.global_filter_state,
                             *lstate.local_filter_state);
  }

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalPiecewiseMergeJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& client,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<MergeJoinGlobalState>(input.global_state);
  if (filter_pushdown && !gstate.skip_filter_pushdown) {
    filter_pushdown->Finalize(client, *gstate.global_filter_state, *this);
  }

  const FirstKey first_key(rhs_orders[0]);
  gstate.table->Finalize(client, {&first_key.range, 1});

  if (PropagatesBuildSide(join_type)) {
    // for FULL/RIGHT OUTER JOIN, initialize found_match to false for every
    // tuple
    gstate.table->InitializeMatches();
  }

  if (gstate.table->Count() == 0 && EmptyResultIfRHSIsEmpty()) {
    // Empty input!
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }

  // Sort the current input child
  gstate.table->Materialize(pipeline, event);

  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
static bool MergeJoinStrictComparison(ExpressionType comparison) {
  return comparison == ExpressionType::COMPARE_LESSTHAN ||
         comparison == ExpressionType::COMPARE_GREATERTHAN;
}

class PiecewiseMergeJoinState : public CachingOperatorState {
 public:
  using WordRow = irs::ordering::WordRow;

  PiecewiseMergeJoinState(ClientContext& client,
                          const PhysicalPiecewiseMergeJoin& op)
    : op(op),
      table(*downCast<MergeJoinGlobalState>(*op.sink_state).table),
      strict(MergeJoinStrictComparison(op.conditions[0].GetComparisonType())),
      left_outer(IsLeftOuterJoin(op.join_type)),
      lhs_keys(client, op, 0U),
      first_key(op.lhs_orders[0]),
      lhs_sort_keys({&first_key.type, 1}, {&first_key.key_modifiers, 1},
                    {&first_key.range, 1}),
      rhs_executor(client),
      pred_executor(client) {
    left_outer.Initialize(STANDARD_VECTOR_SIZE);
    lhs_payload.InitializeEmpty(op.children[0].get().GetTypes());
    lhs_primary.Initialize(client,
                           std::array{lhs_keys.keys.data[0].GetType(),
                                      LogicalType(LogicalType::BLOB)},
                           {true, first_key.is_encoded});
    lhs_order.Initialize(STANDARD_VECTOR_SIZE);
    left_sel.Initialize(STANDARD_VECTOR_SIZE);
    right_sel.Initialize(STANDARD_VECTOR_SIZE);

    // Set up shared data for multiple predicates
    sel.Initialize(STANDARD_VECTOR_SIZE);
    std::vector<LogicalType> condition_types;
    for (auto& order : op.rhs_orders) {
      rhs_executor.AddExpression(*order.expression);
      condition_types.push_back(order.expression->GetReturnType());
    }
    rhs_keys.Initialize(client, condition_types);
    rhs_input.Initialize(client, op.children[1].get().GetTypes());

    if (op.predicate) {
      pred_executor.AddExpression(*op.predicate);
      pred_matches.Initialize();
    }
  }

  const PhysicalPiecewiseMergeJoin& op;
  const PhysicalRangeJoin::GlobalSortedTable& table;
  const bool strict;

  // Block sorting
  DataChunk lhs_payload;
  OuterJoinMarker left_outer;
  PhysicalRangeJoin::JoinKeys lhs_keys;
  const FirstKey first_key;
  irs::KeyVectors lhs_sort_keys;
  DataChunk lhs_primary;
  SelectionVector lhs_order;
  std::array<WordRow, STANDARD_VECTOR_SIZE> lhs_rows;
  idx_t lhs_not_null = 0;

  // Complex scans
  bool first_fetch = true;
  bool finished = true;
  std::optional<PhysicalRangeJoin::SortedTableReader> rhs;
  idx_t left_position = 0;
  idx_t left_matches = 0;
  idx_t right_position = 0;
  SelectionVector left_sel;
  SelectionVector right_sel;
  std::vector<idx_t> right_rows;

  // Secondary predicate shared data
  SelectionVector sel;
  DataChunk rhs_keys;
  DataChunk rhs_input;
  ExpressionExecutor rhs_executor;

  //! Arbitrary expressions
  ExpressionExecutor pred_executor;
  SelectionVector pred_matches;

 public:
  bool SupportsReuse() const override { return true; }

  void Reset() override {
    ResetCachingState();
    left_outer.Reset();
    lhs_payload.Reset();
    first_fetch = true;
    finished = true;
    rhs.reset();
    rhs_keys.Reset();
    rhs_input.Reset();
  }

  idx_t RightNotNull() const { return table.count - table.has_null; }

  bool Matches(const WordRow& left, const WordRow& right) const {
    if (left.word != right.word) {
      return left.word < right.word;
    }
    const auto left_keys = lhs_sort_keys.KeyRows();
    const auto right_keys = table.sorted->KeyRows();
    return strict ? left_keys.Less(left, right_keys, right, 0)
                  : !right_keys.Less(right, left_keys, left, 0);
  }

  void LoadInput(DataChunk& input) {
    const auto count = input.size();
    lhs_primary.Reset();
    auto& primary = lhs_primary.data[0];
    lhs_not_null = count - lhs_keys.Compute(input, primary);

    UnifiedVectorFormat format;
    primary.ToUnifiedFormat(format);
    idx_t valid = 0;
    idx_t without_key = lhs_not_null;
    for (idx_t i = 0; i < count; ++i) {
      if (format.validity.RowIsValid(format.sel->get_index(i))) {
        lhs_rows[valid++].row = i;
      } else {
        lhs_order.set_index(without_key++, i);
      }
    }
    D_ASSERT(valid == lhs_not_null);

    if (first_key.is_encoded) {
      CreateSortKeyHelpers::CreateSortKey(primary, count, first_key.modifiers,
                                          lhs_primary.data[1]);
    }
    lhs_sort_keys.Set(0, lhs_primary.data[first_key.is_encoded]);
    lhs_sort_keys.SortKeys().Load(lhs_rows.data(), lhs_not_null, 0);
  }

  void SortInput(DataChunk& input) {
    LoadInput(input);
    const auto keys = lhs_sort_keys.SortKeys();
    irs::ordering::RadixSortInPlace(std::span{lhs_rows}.first(lhs_not_null),
                                    keys);
    keys.Load(lhs_rows.data(), lhs_not_null, 0);
    for (idx_t i = 0; i < lhs_not_null; ++i) {
      lhs_order.set_index(i, lhs_rows[i].row);
    }

    lhs_payload.Reset();
    lhs_payload.Slice(input, lhs_order, input.size());
    lhs_keys.keys.Slice(lhs_order, input.size());
  }

  void StartMatching() {
    if (!rhs) {
      rhs.emplace(table);
    }
    left_position = 0;
    left_matches = 0;
    right_position = RightNotNull();
    if (lhs_not_null) {
      right_position = rhs->rows.RowsBefore(
        0, right_position,
        [&](const WordRow& right) { return !Matches(lhs_rows[0], right); });
    }
  }

  idx_t NextMatches() {
    rhs->rows.Forget();
    right_rows.clear();
    const auto right_count = RightNotNull();
    idx_t count = 0;
    while (count < STANDARD_VECTOR_SIZE && right_position < right_count) {
      if (left_position == 0) {
        const auto& right = rhs->rows.At(right_position);
        while (left_matches < lhs_not_null &&
               Matches(lhs_rows[left_matches], right)) {
          ++left_matches;
        }
      }
      const auto added = std::min<idx_t>(left_matches - left_position,
                                         STANDARD_VECTOR_SIZE - count);
      for (idx_t i = 0; i < added; ++i) {
        left_sel.set_index(count + i, left_position + i);
        right_sel.set_index(count + i, right_rows.size());
      }
      right_rows.push_back(right_position);
      count += added;
      left_position += added;
      if (left_position == left_matches) {
        left_position = 0;
        ++right_position;
      }
    }
    return count;
  }
};

std::unique_ptr<OperatorState> PhysicalPiecewiseMergeJoin::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<PiecewiseMergeJoinState>(context.client, *this);
}

void PhysicalPiecewiseMergeJoin::ResolveSimpleJoin(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  OperatorState& state_p) const {
  auto& state = downCast<PiecewiseMergeJoinState>(state_p);
  auto& gstate = downCast<MergeJoinGlobalState>(*sink_state);

  D_ASSERT(conditions.size() == 1);
  state.LoadInput(input);
  bool found_match[STANDARD_VECTOR_SIZE] = {};
  if (const auto rhs_not_null = state.RightNotNull()) {
    if (!state.rhs) {
      state.rhs.emplace(*gstate.table);
    }
    const auto last = state.rhs->rows.At(rhs_not_null - 1);
    for (const auto& left :
         std::span{state.lhs_rows}.first(state.lhs_not_null)) {
      found_match[left.row] = state.Matches(left, last);
    }
  }

  // now construct the result based on the join result
  switch (join_type) {
    case JoinType::MARK:
      PhysicalJoin::ConstructMarkJoinResult(
        state.lhs_keys.keys, input, chunk, found_match, gstate.table->has_null);
      break;
    case JoinType::SEMI:
      PhysicalJoin::ConstructSemiJoinResult(input, chunk, found_match);
      break;
    case JoinType::ANTI:
      PhysicalJoin::ConstructAntiJoinResult(input, chunk, found_match);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented join type for merge join"));
  }
}

OperatorResultType PhysicalPiecewiseMergeJoin::ResolveComplexJoin(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  OperatorState& state_p) const {
  auto& state = downCast<PiecewiseMergeJoinState>(state_p);
  auto& gstate = downCast<MergeJoinGlobalState>(*sink_state);
  const auto left_cols = input.ColumnCount();
  const auto tail_cols = conditions.size() - 1;

  do {
    if (state.first_fetch) {
      state.SortInput(input);
      state.lhs_payload.Verify();
      state.StartMatching();
      state.first_fetch = false;
      state.finished = false;
    }
    if (state.finished) {
      if (state.left_outer.Enabled()) {
        // left join: before we move to the next chunk, see if we need to output
        // any vectors that didn't have a match found
        state.left_outer.ConstructLeftJoinResult(state.lhs_payload, chunk);
        state.left_outer.Reset();
      }
      state.first_fetch = true;
      state.finished = false;
      return OperatorResultType::NEED_MORE_INPUT;
    }

    const auto& left_sel = state.left_sel;
    const auto& right_sel = state.right_sel;
    const auto& right_rows = state.right_rows;
    idx_t result_count = state.NextMatches();
    if (result_count == 0) {
      state.finished = true;
    } else {
      // found matches: extract them
      state.rhs->Gather(0, right_rows, state.rhs_input);

      chunk.Reset();
      chunk.Slice(state.lhs_payload, left_sel, result_count);
      chunk.Slice(state.rhs_input, right_sel, result_count, left_cols);

      auto sel = FlatVector::IncrementalSelectionVector();
      if (tail_cols) {
        // If there are more expressions to compute,
        // split the result chunk into the left and right halves
        // so we can compute the values for comparison.
        state.rhs_executor.SetChunk(state.rhs_input);
        state.rhs_keys.Reset();

        auto tail_count = result_count;
        for (size_t cmp_idx = 1; cmp_idx < conditions.size(); ++cmp_idx) {
          Vector left(Vector::Ref(state.lhs_keys.keys.data[cmp_idx]));
          left.Slice(left_sel, result_count);

          auto& right = state.rhs_keys.data[cmp_idx];
          state.rhs_executor.ExecuteExpression(cmp_idx, right);
          right.Slice(right_sel, result_count);

          if (tail_count < result_count) {
            left.Slice(*sel, tail_count);
            right.Slice(*sel, tail_count);
          }
          tail_count = SelectJoinTail(conditions[cmp_idx].GetComparisonType(),
                                      left, right, sel, tail_count, &state.sel);
          sel = &state.sel;
        }

        if (tail_count < result_count) {
          result_count = tail_count;
          if (result_count == 0) {
            // Need to reset here otherwise we may use the non-flat chunk when
            // constructing LEFT/OUTER
            chunk.Reset();
          } else {
            chunk.Slice(*sel, result_count);
          }
        }
      }

      // Apply any arbitrary predicate
      if (predicate) {
        result_count =
          state.pred_executor.SelectExpression(chunk, state.pred_matches);
        chunk.Slice(state.pred_matches, result_count);
        for (idx_t i = 0; i < result_count; i++) {
          state.pred_matches.set_index(
            i, sel->get_index(state.pred_matches.get_index(i)));
        }
        sel = &state.pred_matches;
      }

      // found matches: mark the found matches if required
      if (state.left_outer.Enabled()) {
        for (idx_t i = 0; i < result_count; i++) {
          state.left_outer.SetMatch(left_sel.get_index(sel->get_index(i)));
        }
      }
      if (gstate.table->found_match) {
        for (idx_t i = 0; i < result_count; i++) {
          StoreRacy(
            gstate.table
              ->found_match[right_rows[right_sel.get_index(sel->get_index(i))]],
            true);
        }
      }
      chunk.Verify();
    }
  } while (chunk.size() == 0);
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

OperatorResultType PhysicalPiecewiseMergeJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate_p, OperatorState& state) const {
  auto& gstate = downCast<MergeJoinGlobalState>(*sink_state);

  if (gstate.Count() == 0) {
    // empty RHS
    if (!EmptyResultIfRHSIsEmpty()) {
      ConstructEmptyJoinResult(join_type, gstate.table->has_null, input, chunk);
      return OperatorResultType::NEED_MORE_INPUT;
    } else {
      return OperatorResultType::FINISHED;
    }
  }

  input.Verify();
  switch (join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
      // simple joins can have max STANDARD_VECTOR_SIZE matches per chunk
      ResolveSimpleJoin(context, input, chunk, state);
      return OperatorResultType::NEED_MORE_INPUT;
    case JoinType::LEFT:
    case JoinType::INNER:
    case JoinType::RIGHT:
    case JoinType::OUTER:
      return ResolveComplexJoin(context, input, chunk, state);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unimplemented type for piecewise merge loop join!"));
  }
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class PiecewiseJoinGlobalScanState : public GlobalSourceState {
 public:
  explicit PiecewiseJoinGlobalScanState(
    const PhysicalRangeJoin::GlobalSortedTable& table)
    : table(table) {}

  const PhysicalRangeJoin::GlobalSortedTable& table;
  std::atomic<idx_t> next_block{0};
  std::atomic<idx_t> rows_scanned{0};

 public:
  idx_t MaxThreads() override { return table.BlockCount(); }
};

class PiecewiseJoinLocalScanState : public LocalSourceState {
 public:
  PiecewiseJoinLocalScanState(ClientContext& client,
                              const PhysicalRangeJoin::GlobalSortedTable& table)
    : rhs(table) {
    rhs_chunk.Initialize(client, table.payload_types);
  }

  PhysicalRangeJoin::SortedTableReader rhs;
  std::vector<idx_t> unmatched;
  DataChunk rhs_chunk;
};

std::unique_ptr<GlobalSourceState>
PhysicalPiecewiseMergeJoin::GetGlobalSourceState(ClientContext& context) const {
  auto& gsink = downCast<MergeJoinGlobalState>(*sink_state);
  return std::make_unique<PiecewiseJoinGlobalScanState>(*gsink.table);
}

ProgressData PhysicalPiecewiseMergeJoin::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& state = downCast<PiecewiseJoinGlobalScanState>(gstate);
  const auto total = state.table.Count();
  if (total == 0) {
    return ProgressData{1.0, 1.0, false};
  }
  return ProgressData{double(state.rows_scanned.load()), double(total), false};
}

std::unique_ptr<LocalSourceState>
PhysicalPiecewiseMergeJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<PiecewiseJoinLocalScanState>(
    context.client, downCast<PiecewiseJoinGlobalScanState>(gstate).table);
}

SourceResultType PhysicalPiecewiseMergeJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& result,
  OperatorSourceInput& source) const {
  D_ASSERT(PropagatesBuildSide(join_type));
  // check if we need to scan any unmatched tuples from the RHS for the
  // full/right outer join
  auto& gsink = downCast<MergeJoinGlobalState>(*sink_state);
  auto& gsource = downCast<PiecewiseJoinGlobalScanState>(source.global_state);

  // RHS was empty, so nothing to do?
  if (!gsink.table->count) {
    return SourceResultType::FINISHED;
  }

  // if the LHS is exhausted in a FULL/RIGHT OUTER JOIN, we scan the found_match
  // for any chunks we still need to output
  const auto found_match = gsink.table->found_match.get();

  auto& lsource = downCast<PiecewiseJoinLocalScanState>(source.local_state);
  auto& table = *gsink.table;
  auto& rhs_chunk = lsource.rhs_chunk;
  auto& unmatched = lsource.unmatched;
  while (result.size() == 0) {
    const auto block = gsource.next_block++;
    if (block >= table.BlockCount()) {
      return SourceResultType::FINISHED;
    }

    // figure out which tuples didn't find a match in the RHS
    unmatched.clear();
    const auto begin = table.BlockStart(block);
    const auto count = table.BlockSize(block);
    for (idx_t i = 0; i < count; i++) {
      if (!found_match[begin + i]) {
        unmatched.push_back(i);
      }
    }

    if (!unmatched.empty()) {
      // if there were any tuples that didn't find a match, output them
      lsource.rhs.rows.Forget();
      lsource.rhs.Gather(begin, unmatched, rhs_chunk);
      const idx_t left_column_count = children[0].get().GetTypes().size();
      for (idx_t col_idx = 0; col_idx < left_column_count; ++col_idx) {
        ConstantVector::SetNull(result.data[col_idx],
                                count_t(unmatched.size()));
      }
      const idx_t right_column_count = children[1].get().GetTypes().size();
      for (idx_t col_idx = 0; col_idx < right_column_count; ++col_idx) {
        result.data[left_column_count + col_idx].Reference(
          rhs_chunk.data[col_idx]);
      }
    }
    gsource.rows_scanned.fetch_add(count, std::memory_order_relaxed);
  }

  return SourceResultType::HAVE_MORE_OUTPUT;
}

}  // namespace duckdb
