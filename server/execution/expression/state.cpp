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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

void ExpressionState::AddChild(const Expression& child_expr) {
  types.push_back(child_expr.GetReturnType());
  auto child_state = ExpressionExecutor::InitializeState(child_expr, root);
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

ExpressionState::ExpressionState(const Expression& expr,
                                 ExpressionExecutorState& root)
  : expr(expr), root(root) {}

ExpressionExecutorState::ExpressionExecutorState() {}

void ExpressionState::Verify(ExpressionExecutorState& root_executor) {
  D_ASSERT(&root_executor == &root);
  for (auto& entry : child_states) {
    entry->Verify(root_executor);
  }
}

void ExpressionState::ResetDictionaryStates() {
  for (const auto& child : child_states) {
    child->ResetDictionaryStates();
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
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  D_ASSERT(executor);
  root_state->Verify(*this);
#endif
}

}  // namespace duckdb
