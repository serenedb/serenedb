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

#include "server/planner/expression/conjunction.hpp"

#include <random>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/expression/filter_order.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

bool ExpressionExecutor::ExecuteUndecided(ExpressionState& state, idx_t operand,
                                          UndecidedRows& rows,
                                          const Vector& decided,
                                          const SelectionVector* sel,
                                          idx_t count) {
  auto& operand_state = *state.child_states[operand];
  auto& result = state.intermediate_chunk.data[operand];
  const auto undecided =
    rows.guarded[operand] ? rows.Select(decided, sel, count) : count;
  if (undecided == 0) {
    return false;
  }
  if (undecided == count) {
    Execute(operand_state.expr, &operand_state, sel, count, result);
    return true;
  }
  Execute(operand_state.expr, &operand_state, &rows.input, undecided, result);
  result.Slice(rows.positions, count);
  return true;
}

struct ConjunctionState : public OperandState {
  ConjunctionState(const Expression& expr, ExpressionExecutorState& root)
    : OperandState(expr, root), undecided(expr) {
    if (HasContext()) {
      adaptive_filter = std::make_unique<AdaptiveFilter>(
        OrderOf(expr, Settings::Get<FilterReorderSetting>(GetContext())));
      adaptive_filter->SetLogger(GetContext().logger);
    } else {
      static constexpr auto kDefaultReorder =
        EnumFromString<FilterReorder>(FilterReorderSetting::DefaultValue);
      adaptive_filter =
        std::make_unique<AdaptiveFilter>(OrderOf(expr, kDefaultReorder));
    }
  }

  std::unique_ptr<AdaptiveFilter> adaptive_filter;
  UndecidedRows undecided;
};

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConjunctionExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ConjunctionState>(expr, root);
  for (auto& child : expr.GetChildren()) {
    result->AddOperand(*child);
  }
  if (expr.GetChildren().size() > 1) {
    for (idx_t i = 0; i < 2; i++) {
      result->types.emplace_back(LogicalType::BOOLEAN);
      result->initialize.push_back(true);
    }
  }

  result->Finalize();
  return std::move(result);
}

void ExpressionExecutor::Execute(const BoundConjunctionExpression& expr,
                                 ExpressionState* state_p,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  auto& state = downCast<ConjunctionState>(*state_p);
  auto& chunk = state.intermediate_chunk;
  chunk.Reset();
  const auto child_count = expr.GetChildren().size();
  Execute(*expr.GetChildren()[0], state.child_states[0].get(), sel, count,
          chunk.data[0]);
  result.Reference(chunk.data[0]);
  for (idx_t i = 1;
       i < child_count &&
       ExecuteUndecided(state, i, state.undecided, result, sel, count);
       i++) {
    const auto scratch = child_count + i % 2;
    chunk.ResetColumn(scratch);
    auto& intermediate = chunk.data[scratch];
    // AND/OR together
    switch (expr.GetExpressionType()) {
      case ExpressionType::CONJUNCTION_AND:
        VectorOperations::And(chunk.data[i], result, intermediate);
        break;
      case ExpressionType::CONJUNCTION_OR:
        VectorOperations::Or(chunk.data[i], result, intermediate);
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unknown conjunction type!"));
    }
    result.Reference(intermediate);
  }
}

RowMask ExpressionExecutor::Match(const BoundConjunctionExpression& expr,
                                  ExpressionState& state_p,
                                  const SelectionVector* sel,
                                  const RowMask& among) {
  auto& state = downCast<ConjunctionState>(state_p);
  const bool is_and =
    expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
  const auto filter_state = state.adaptive_filter->BeginFilter();
  const auto& permutation = state.adaptive_filter->GetPermutation();
  RowMask open = among;
  for (idx_t i = 0; i < expr.GetChildren().size() && open.Any(); i++) {
    const auto matches = MatchOperand(state, permutation[i], sel, open);
    if (is_and) {
      open &= matches;
    } else {
      open -= matches;
    }
  }
  state.adaptive_filter->EndFilter(filter_state);
  if (is_and) {
    return open;
  }
  RowMask matches = among;
  matches -= open;
  return matches;
}

}  // namespace duckdb
