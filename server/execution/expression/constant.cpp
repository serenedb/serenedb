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

#include "server/planner/expression/constant.hpp"

#include <memory>
#include <optional>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/executor.hpp"

namespace duckdb {
namespace {

struct ConstantState final : ExpressionState {
  using ExpressionState::ExpressionState;

  std::optional<Vector> value;
};

}  // namespace

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConstantExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ConstantState>(expr, root);
  result->Finalize();
  return result;
}

void ExpressionExecutor::Execute(const BoundConstantExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.GetValue().type() == expr.GetReturnType());
  auto& value = downCast<ConstantState>(*state).value;
  if (!value) {
    value.emplace(expr.GetValue(), count_t(count));
  }
  result.Slice(*value, 0, count);
}

}  // namespace duckdb
