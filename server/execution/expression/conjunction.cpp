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

struct ConjunctionState : public ExpressionState {
  ConjunctionState(const Expression& expr, ExpressionExecutorState& root)
    : ExpressionState(expr, root), undecided(expr) {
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
  SelectionVector& TempTrue() {
    if (!temp_true.data()) {
      temp_true.Initialize(STANDARD_VECTOR_SIZE);
    }
    return temp_true;
  }

  SelectionVector& TempFalse() {
    if (!temp_false.data()) {
      temp_false.Initialize(STANDARD_VECTOR_SIZE);
    }
    return temp_false;
  }

  std::unique_ptr<AdaptiveFilter> adaptive_filter;
  UndecidedRows undecided;

 private:
  SelectionVector temp_true;
  SelectionVector temp_false;
};

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConjunctionExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ConjunctionState>(expr, root);
  for (auto& child : expr.GetChildren()) {
    result->AddChild(*child);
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
        throw InternalException("Unknown conjunction type!");
    }
    result.Reference(intermediate);
  }
}

idx_t ExpressionExecutor::Select(const BoundConjunctionExpression& expr,
                                 ExpressionState* state_p,
                                 const SelectionVector* sel, idx_t count,
                                 SelectionVector* true_sel,
                                 SelectionVector* false_sel) {
  auto& state = downCast<ConjunctionState>(*state_p);

  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    // get runtime statistics
    auto filter_state = state.adaptive_filter->BeginFilter();
    const auto& permutation = state.adaptive_filter->GetPermutation();
    const SelectionVector* current_sel = sel;
    idx_t current_count = count;
    idx_t false_count = 0;

    optional_ptr<SelectionVector> temp_false;
    if (false_sel) {
      temp_false = &state.TempFalse();
    }
    if (!true_sel) {
      true_sel = &state.TempTrue();
    }
    for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
      idx_t tcount =
        Select(*expr.GetChildren()[permutation[i]],
               state.child_states[permutation[i]].get(), current_sel,
               current_count, true_sel, temp_false.get());
      idx_t fcount = current_count - tcount;
      if (fcount > 0 && false_sel) {
        // move failing tuples into the false_sel
        // tuples passed, move them into the actual result vector
        for (idx_t i = 0; i < fcount; i++) {
          false_sel->set_index(false_count++, temp_false->get_index(i));
        }
      }
      state.adaptive_filter->Passed(filter_state, i, current_count, tcount);
      current_count = tcount;
      if (current_count == 0) {
        break;
      }
      if (current_count < count) {
        // tuples were filtered out: move on to using the true_sel to only
        // evaluate passing tuples in subsequent iterations
        current_sel = true_sel;
      }
    }
    // adapt runtime statistics
    state.adaptive_filter->EndFilter(filter_state);
    return current_count;
  } else {
    // get runtime statistics
    auto filter_state = state.adaptive_filter->BeginFilter();
    const auto& permutation = state.adaptive_filter->GetPermutation();

    const SelectionVector* current_sel = sel;
    idx_t current_count = count;
    idx_t result_count = 0;

    optional_ptr<SelectionVector> temp_true;
    if (true_sel) {
      temp_true = &state.TempTrue();
    }
    if (!false_sel) {
      false_sel = &state.TempFalse();
    }
    for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
      idx_t tcount =
        Select(*expr.GetChildren()[permutation[i]],
               state.child_states[permutation[i]].get(), current_sel,
               current_count, temp_true.get(), false_sel);
      state.adaptive_filter->Passed(filter_state, i, current_count,
                                    current_count - tcount);
      if (tcount > 0) {
        if (true_sel) {
          // tuples passed, move them into the actual result vector
          for (idx_t i = 0; i < tcount; i++) {
            true_sel->set_index(result_count++, temp_true->get_index(i));
          }
        }
        // now move on to check only the non-passing tuples
        current_count -= tcount;
        current_sel = false_sel;
      }
    }
    if (true_sel) {
      true_sel->Sort(result_count);
    }

    // adapt runtime statistics
    state.adaptive_filter->EndFilter(filter_state);
    return result_count;
  }
}

}  // namespace duckdb
