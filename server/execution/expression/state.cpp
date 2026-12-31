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

#include "server/execution/expression/state.hpp"

#include <algorithm>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

void ExpressionState::AddChild(const Expression& child_expr) {
  types.push_back(child_expr.GetReturnType());
  auto child_state = ExpressionExecutor::InitializeState(child_expr, root);
  if (child_state->only_column.IsValid()) {
    depends_on_more |=
      only_column.IsValid() && only_column != child_state->only_column;
    only_column = child_state->only_column;
  }
  depends_on_more |= child_state->depends_on_more;
  child_states.push_back(std::move(child_state));

  auto expr_class = child_expr.GetExpressionClass();
  auto initialize_child = expr_class != ExpressionClass::BOUND_REF &&
                          expr_class != ExpressionClass::BOUND_CONSTANT &&
                          expr_class != ExpressionClass::BOUND_PARAMETER;
  initialize.push_back(initialize_child);
}

void ExpressionState::Finalize() {
  if (types.empty()) {
    return;
  }
  intermediate_chunk.Initialize(GetAllocator(), types, initialize);
}

Allocator& ExpressionState::GetAllocator() {
  return root.executor->GetAllocator();
}

bool ExpressionState::HasContext() { return root.executor->HasContext(); }

ClientContext* ExpressionState::TryGetContext() {
  return HasContext() ? &root.executor->GetContext() : nullptr;
}

void ExpressionState::InterruptCheck() {
  if (auto* const context = TryGetContext()) {
    context->InterruptCheck();
  }
}

ClientContext& ExpressionState::GetContext() {
  if (!HasContext()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot use ",
              SQLQuotedIdentifier::ToString(
                downCast<BoundFunctionExpression>(expr).Function().GetName()),
              " in this context"));
  }
  return root.executor->GetContext();
}

static bool TakesRemainder(const Expression& operand) {
  return ExpressionIterator::AnyNode(operand, [](const Expression& node) {
    return node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(node)
               .Function()
               .GetPrimaryName() == "%";
  });
}

void OperandState::AddOperand(const Expression& operand) {
  AddChild(operand);
  costs.push_back(operand.CanThrow() || operand.IsVolatile() ||
                      TakesRemainder(operand)
                    ? NEEDED_ROWS_ONLY
                    : ExpressionHeuristics::Cost(operand));
}

bool OperandState::IsCheapOnAllRows(idx_t operand, idx_t needed_rows,
                                    idx_t row_count) const {
  static constexpr idx_t MAX_COST_PER_NEEDED_ROW = 256;
  return costs[operand] * row_count <= needed_rows * MAX_COST_PER_NEEDED_ROW;
}

const SelectionVector& OperandState::Place(
  const RowMask& rows, optional_ptr<const SelectionVector> sel,
  SelectionVector& target) {
  if (target.Capacity() < rows.size()) {
    target.Initialize(std::max<idx_t>(rows.size(), STANDARD_VECTOR_SIZE));
  }
  rows.Select(sel, &target, nullptr);
  return target;
}

void ExpressionState::Verify(ExpressionExecutorState& root_executor) {
  D_ASSERT(&root_executor == &root);
  for (auto& entry : child_states) {
    entry->Verify(root_executor);
  }
}

UndecidedRows::UndecidedRows(const Expression& expr)
  : deciding_value(
      expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
      expr.GetExpressionType() != ExpressionType::COMPARE_BETWEEN) {
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& operand) {
    guarded.push_back(operand.IsObservable());
  });
}

idx_t UndecidedRows::Select(const Vector& decided, const SelectionVector* sel,
                            idx_t count) {
  if (!input.data()) {
    input.Initialize();
    positions.Initialize();
  }
  const auto values = decided.Values<bool>();
  idx_t undecided = 0;
  for (idx_t row = 0; row < count; row++) {
    const auto value = values[row];
    const bool is_undecided =
      !value.IsValid() || value.GetValue() != deciding_value;
    positions.set_index(row, is_undecided ? undecided : 0);
    input.AppendIf(undecided, sel ? sel->get_index(row) : row, is_undecided);
  }
  return undecided;
}

void ExpressionExecutorState::Verify() {
#ifdef DEBUG
  DUCKDB_DEBUG_VERIFY_GUARD();
  D_ASSERT(executor);
  root_state->Verify(*this);
#endif
}

}  // namespace duckdb
