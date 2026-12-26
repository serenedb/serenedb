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

#include "iresearch/core_functions/scalar/map_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct SwitchFunctionBindData : FunctionData {
  explicit SwitchFunctionBindData(const LogicalType& return_type_p,
                                  idx_t map_index_p)
    : return_type(return_type_p), map_index(map_index_p) {}

  LogicalType return_type;
  idx_t map_index;

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<SwitchFunctionBindData>(other_p);
    if (return_type != other.return_type) {
      return false;
    }
    if (map_index != other.map_index) {
      return false;
    }
    return true;
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<SwitchFunctionBindData>(return_type, map_index);
  }
};

//! Which argument holds the cases map is a property of the overload that was
//! resolved, not of the argument types: a MAP-typed key argument makes the
//! types ambiguous. Each variation binds its own index.
template<idx_t MAP_INDEX>
std::unique_ptr<FunctionData> SwitchBindReturnType(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  constexpr idx_t map_index = MAP_INDEX;
  D_ASSERT(map_index < arguments.size());
  auto& cases = arguments[map_index];
  if (cases->HasParameter()) {
    throw ParameterNotResolvedException();
  }
  if (cases->IsFoldable() &&
      ExpressionExecutor::EvaluateScalar(context, *cases).IsNull()) {
    return std::make_unique<SwitchFunctionBindData>(
      input.GetBoundFunction().GetReturnType(), DConstants::INVALID_INDEX);
  }
  if (cases->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    throw BinderException("SWITCH expected a constant map for the cases");
  }
  auto& func = downCast<BoundFunctionExpression>(*cases);
  if (func.Function().GetName() != "map" || !cases->IsFoldable()) {
    throw BinderException("SWITCH expected a constant map for the cases");
  }
  auto map_value = ExpressionExecutor::EvaluateScalar(context, *cases);
  auto values_type = MapType::ValueType(map_value.type());
  return std::make_unique<SwitchFunctionBindData>(values_type, map_index);
}

void ExtractConstantExprFromList(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  std::vector<std::unique_ptr<Expression>>& result) {
  if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    throw BinderException("Expected a function for the cases");
  }
  auto& list_function = downCast<BoundFunctionExpression>(*expr);
  if (list_function.Function().GetName() != "list_value") {
    throw BinderException("Expected a list function");
  }
  if (list_function.GetChildren().empty()) {
    throw BinderException("No values provided for SWITCH expression");
  }
  for (auto& list_child : list_function.GetChildrenMutable()) {
    if (BoundCastExpression::IsCast(*list_child) && list_child->IsFoldable()) {
      list_child = std::make_unique<BoundConstantExpression>(
        ExpressionExecutor::EvaluateScalar(context, *list_child));
    }
    if (list_child->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      throw NotImplementedException(
        "Only constant expressions are supported for keys inside SWITCH");
    }
    result.push_back(std::move(list_child));
  }
}

std::unique_ptr<Expression> SwitchBindExpression(
  FunctionBindExpressionInput& input) {
  auto function_data = downCast<SwitchFunctionBindData>(*input.bind_data);
  auto result =
    std::make_unique<BoundCaseExpression>(function_data.return_type);
  idx_t map_index = function_data.map_index;
  if (map_index == DConstants::INVALID_INDEX) {
    return std::make_unique<BoundConstantExpression>(
      Value(function_data.return_type));
  }
  std::unique_ptr<Expression> base_expr = nullptr;
  std::unique_ptr<Expression> default_expr = nullptr;

  if (map_index == 1) {
    base_expr = std::move(input.children[0]);
  }

  if (input.children.size() > map_index + 1) {
    // If there is an argument after the map_index, we have a default expression
    default_expr = std::move(input.children[map_index + 1]);
  }
  std::unique_ptr<Expression> cases;
  if (BoundCastExpression::IsCast(*input.children[map_index])) {
    auto& cast_expr =
      downCast<BoundFunctionExpression>(*input.children[map_index]);
    if (BoundCastExpression::Child(cast_expr).GetExpressionClass() !=
        ExpressionClass::BOUND_FUNCTION) {
      throw BinderException("SWITCH expected a map function for the cases");
    }
    cases = std::move(BoundCastExpression::ChildMutable(cast_expr));
  } else if (input.children[map_index]->GetExpressionClass() ==
             ExpressionClass::BOUND_FUNCTION) {
    cases = std::move(input.children[map_index]);
  } else {
    throw BinderException("SWITCH expected a map function for the cases");
  }
  auto& cases_func = downCast<BoundFunctionExpression>(*cases);
  D_ASSERT(cases_func.GetChildren().size() == 2);

  std::vector<std::unique_ptr<Expression>> keys_unpacked;
  std::vector<std::unique_ptr<Expression>> values_unpacked;
  ExtractConstantExprFromList(input.context, cases_func.GetChildrenMutable()[0],
                              keys_unpacked);
  ExtractConstantExprFromList(input.context, cases_func.GetChildrenMutable()[1],
                              values_unpacked);

  result->CaseChecksMutable().reserve(keys_unpacked.size());
  for (idx_t i = 0; i < keys_unpacked.size(); i++) {
    BoundCaseCheck case_check;
    if (base_expr) {
      auto max_type =
        LogicalType::MaxLogicalType(input.context, base_expr->GetReturnType(),
                                    keys_unpacked[i]->GetReturnType());
      case_check.when_expr = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, base_expr->Copy(),
        BoundCastExpression::AddCastToType(
          input.context, std::move(keys_unpacked[i]), max_type));
    } else {
      case_check.when_expr = BoundCastExpression::AddCastToType(
        input.context, std::move(keys_unpacked[i]), LogicalType::BOOLEAN);
    }
    auto then_type = values_unpacked[i]->GetReturnType();
    if (!LogicalType::TryGetMaxLogicalType(input.context,
                                           function_data.return_type, then_type,
                                           function_data.return_type)) {
      // LCOV_EXCL_START
      throw BinderException(
        "Cannot mix values of type %s and %s in CASE expression - an explicit "
        "cast is required",
        function_data.return_type.ToString(), then_type.ToString());
      // LCOV_EXCL_STOP
    }
    case_check.then_expr = std::move(values_unpacked[i]);
    result->CaseChecksMutable().push_back(std::move(case_check));
  }
  if (default_expr) {
    result->ElseMutable() = std::move(default_expr);
  } else {
    result->ElseMutable() = BoundCastExpression::AddCastToType(
      input.context, std::make_unique<BoundConstantExpression>(Value()),
      function_data.return_type);
  }
  return std::move(result);
}

}  // namespace

ScalarFunctionSet SwitchFun::GetFunctions() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");
  ScalarFunctionSet func_set;

  // each variation is paired with the bind function matching the position of
  // its MAP(K, V) parameter
  std::vector<std::pair<std::vector<std::pair<Identifier, LogicalType>>,
                        bind_scalar_function_t>>
    function_variations = {
      {{{"key", key_type}, {"map", LogicalType::MAP(key_type, val_type)}},
       SwitchBindReturnType<1>},
      {{{"key", key_type},
        {"map", LogicalType::MAP(key_type, val_type)},
        {"value", val_type}},
       SwitchBindReturnType<1>},
      {{{"map", LogicalType::MAP(key_type, val_type)}, {"value", val_type}},
       SwitchBindReturnType<0>},
      {{{"map", LogicalType::MAP(key_type, val_type)}},
       SwitchBindReturnType<0>}};

  for (const auto& variation : function_variations) {
    auto switch_expression = ScalarFunction(
      std::vector<LogicalType>{}, val_type, nullptr, variation.second, nullptr);
    for (const auto& param : variation.first) {
      switch_expression.GetSignature().AddParameter(param.first, param.second);
    }
    switch_expression.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    switch_expression.SetBindExpressionCallback(SwitchBindExpression);
    func_set.AddFunction(std::move(switch_expression));
  }

  return func_set;
}

}  // namespace duckdb
