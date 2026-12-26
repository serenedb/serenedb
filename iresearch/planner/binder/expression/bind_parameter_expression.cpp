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

#include "iresearch/main/client_context.hpp"
#include "iresearch/main/prepared_statement.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(ParameterExpression& expr,
                                            idx_t depth) {
  auto parameters = binder.GetParameters();
  auto parameter_id = expr.Identifier();

  if (parameters) {
    // Check if a parameter value has already been supplied (named params take
    // precedence)
    auto& parameter_data = parameters->GetParameterData();
    auto param_data_it = parameter_data.find(parameter_id);
    if (param_data_it != parameter_data.end()) {
      // it has! emit a constant directly
      auto& data = param_data_it->second;
      auto return_type = parameters->GetReturnType(parameter_id);
      bool is_literal = return_type.id() == LogicalTypeId::INTEGER_LITERAL ||
                        return_type.id() == LogicalTypeId::STRING_LITERAL;
      auto constant =
        std::make_unique<BoundConstantExpression>(data.GetValue());
      constant->SetAlias(expr.GetAlias());
      if (is_literal) {
        return BindResult(std::move(constant));
      }
      auto cast = BoundCastExpression::AddCastToType(
        binder, std::move(constant), return_type);
      return BindResult(std::move(cast));
    }
  }
  // No explicit parameter value supplied; fall back to a user variable of the
  // same name.
  if (binder.GetBindingMode() != BindingMode::PREPARE &&
      PreparedStatement::AllowsUserVariableFallback(parameter_id)) {
    Value variable_value;
    if (context.config.GetUserVariable(parameter_id, variable_value)) {
      auto constant = std::make_unique<BoundConstantExpression>(variable_value);
      constant->SetAlias(expr.GetAlias());
      return BindResult(std::move(constant));
    }
  }
  if (!parameters) {
    throw BinderException(
      "Unexpected prepared parameter. This type of statement can't be "
      "prepared!");
  }

  auto bound_parameter = parameters->BindParameterExpression(expr);
  return BindResult(std::move(bound_parameter));
}

}  // namespace duckdb
