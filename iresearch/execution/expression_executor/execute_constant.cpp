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

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>
#include <utility>

#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

class ConstantState : public ExpressionState {
 public:
  ConstantState(const Expression& expr, ExpressionExecutorState& root,
                const Value& value)
    : ExpressionState{expr, root} {
    if (!HasPlainElements(value)) {
      return;
    }
    Vector constant{value, count_t(1ULL)};
    _elements.emplace(
      std::move(value.type().InternalType() == PhysicalType::LIST
                  ? ListVector::GetChildMutable(constant)
                  : ArrayVector::GetChildMutable(constant)));
  }

  void Execute(const Value& value, count_t count, Vector& result) const {
    if (_elements) {
      ConstantVector::ReferenceElements(result, *_elements, count);
    } else {
      result.Reference(value, count);
    }
  }

 private:
  static bool HasPlainElements(const Value& value) {
    const auto type = value.type().InternalType();
    if (value.IsNull() ||
        (type != PhysicalType::LIST && type != PhysicalType::ARRAY)) {
      return false;
    }
    return absl::c_none_of(ListOrArrayChildren(value), [](const Value& child) {
      return child.IsNull() || child.type().IsNested();
    });
  }

  std::optional<Vector> _elements;
};

Value ValueOf(const BoundParameterExpression& expr) {
  const auto& parameter = expr.ParameterData();
  return parameter ? parameter->GetValue() : Value();
}

}  // namespace

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConstantExpression& expr, ExpressionExecutorState& root) {
  return std::make_unique<ConstantState>(expr, root, expr.GetValue());
}

void ExpressionExecutor::Execute(const BoundConstantExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.GetValue().type() == expr.GetReturnType());
  downCast<ConstantState>(*state).Execute(expr.GetValue(), count_t(count),
                                          result);
}

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundParameterExpression& expr, ExpressionExecutorState& root) {
  return std::make_unique<ConstantState>(expr, root, ValueOf(expr));
}

void ExpressionExecutor::Execute(const BoundParameterExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.ParameterData());
  D_ASSERT(expr.ParameterData()->return_type == expr.GetReturnType());
  D_ASSERT(expr.ParameterData()->GetValue().type() == expr.GetReturnType());
  downCast<ConstantState>(*state).Execute(expr.ParameterData()->GetValue(),
                                          count_t(count), result);
}

}  // namespace duckdb
