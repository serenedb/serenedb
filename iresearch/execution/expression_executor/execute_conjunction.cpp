////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <random>

#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/adaptive_filter.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct ConjunctionState : public OperandState {
  ConjunctionState(const Expression& expr, ExpressionExecutorState& root)
    : OperandState(expr, root) {
    if (HasContext()) {
      adaptive_filter = std::make_unique<AdaptiveFilter>(
        expr, Settings::Get<FilterReorderSetting>(GetContext()));
      adaptive_filter->SetLogger(GetContext().logger);
    } else {
      static constexpr auto kDefaultReorder =
        EnumFromString<FilterReorder>(FilterReorderSetting::DefaultValue);
      adaptive_filter = std::make_unique<AdaptiveFilter>(expr, kDefaultReorder);
    }
  }

  std::unique_ptr<AdaptiveFilter> adaptive_filter;
};

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConjunctionExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ConjunctionState>(expr, root);
  for (auto& child : expr.GetChildren()) {
    result->AddOperand(*child);
  }
  if (expr.GetChildren().size() > 1) {
    for (idx_t i = 0; i < 2; i++) {
      result->types.push_back(LogicalType::BOOLEAN);
      result->initialize.push_back(true);
    }
  }

  result->Finalize();
  return std::move(result);
}

void ExpressionExecutor::Execute(const BoundConjunctionExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  // execute the children
  state->intermediate_chunk.Reset();
  const auto child_count = expr.GetChildren().size();
  for (idx_t i = 0; i < child_count; i++) {
    auto& current_result = state->intermediate_chunk.data[i];
    Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count,
            current_result);
    if (i == 0) {
      // move the result
      result.Reference(current_result);
    } else {
      const auto scratch = child_count + i % 2;
      state->intermediate_chunk.ResetColumn(scratch);
      auto& intermediate = state->intermediate_chunk.data[scratch];
      // AND/OR together
      switch (expr.GetExpressionType()) {
        case ExpressionType::CONJUNCTION_AND:
          VectorOperations::And(current_result, result, intermediate);
          break;
        case ExpressionType::CONJUNCTION_OR:
          VectorOperations::Or(current_result, result, intermediate);
          break;
        default:
          throw InternalException("Unknown conjunction type!");
      }
      result.Reference(intermediate);
    }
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
