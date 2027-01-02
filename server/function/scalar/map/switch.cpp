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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/invoke.hpp"

namespace duckdb {
namespace {

struct SwitchFunctionBindData : FunctionData {
  explicit SwitchFunctionBindData(idx_t map_index_p) : map_index(map_index_p) {}

  idx_t map_index;

  bool Equals(const FunctionData& other_p) const override {
    return map_index == downCast<SwitchFunctionBindData>(other_p).map_index;
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<SwitchFunctionBindData>(map_index);
  }
};

//! Which argument holds the cases map is a property of the overload that was
//! resolved, not of the argument types: a MAP-typed key argument makes the
//! types ambiguous. Each variation binds its own index.
template<idx_t MAP_INDEX>
std::unique_ptr<FunctionData> SwitchBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  constexpr idx_t map_index = MAP_INDEX;
  D_ASSERT(map_index < arguments.size());
  auto& cases = arguments[map_index];
  if (cases->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (cases->IsFoldable() &&
      ExpressionExecutor::EvaluateScalar(context, *cases).IsNull()) {
    return std::make_unique<SwitchFunctionBindData>(DConstants::INVALID_INDEX);
  }
  if (cases->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("SWITCH expected a constant map for the cases"));
  }
  auto& func = downCast<BoundFunctionExpression>(*cases);
  if (func.Function().GetName() != "map" || !cases->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("SWITCH expected a constant map for the cases"));
  }
  return std::make_unique<SwitchFunctionBindData>(map_index);
}

void ExtractConstantExprFromList(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  std::vector<std::unique_ptr<Expression>>& result) {
  if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("Expected a function for the cases"));
  }
  auto& list_function = downCast<BoundFunctionExpression>(*expr);
  if (list_function.Function().GetName() != "list_value") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("Expected a list function"));
  }
  if (list_function.GetChildren().empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("No values provided for SWITCH expression"));
  }
  for (auto& list_child : list_function.GetChildrenMutable()) {
    if (BoundCastExpression::IsCast(*list_child) && list_child->IsFoldable()) {
      list_child = std::make_unique<BoundConstantExpression>(
        ExpressionExecutor::EvaluateScalar(context, *list_child));
    }
    if (list_child->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "Only constant expressions are supported for keys inside SWITCH"));
    }
    result.push_back(std::move(list_child));
  }
}

std::unique_ptr<Expression> SwitchBindExpression(
  FunctionBindExpressionInput& input) {
  const auto map_index =
    downCast<SwitchFunctionBindData>(*input.bind_data).map_index;
  const auto& return_type = input.bound_function.GetReturnType();
  if (map_index == DConstants::INVALID_INDEX) {
    return std::make_unique<BoundConstantExpression>(Value(return_type));
  }
  auto result = std::make_unique<BoundCaseExpression>(return_type);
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                      ERR_MSG("SWITCH expected a map function for the cases"));
    }
    cases = std::move(BoundCastExpression::ChildMutable(cast_expr));
  } else if (input.children[map_index]->GetExpressionClass() ==
             ExpressionClass::BOUND_FUNCTION) {
    cases = std::move(input.children[map_index]);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("SWITCH expected a map function for the cases"));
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
    case_check.when_expr = std::move(keys_unpacked[i]);
    case_check.then_expr = BoundCastExpression::AddCastToType(
      input.context, std::move(values_unpacked[i]), return_type);
    result->CaseChecksMutable().push_back(std::move(case_check));
  }
  if (!default_expr) {
    default_expr =
      std::make_unique<BoundConstantExpression>(Value(return_type));
  }
  result->ElseMutable() = BoundCastExpression::AddCastToType(
    input.context, std::move(default_expr), return_type);
  if (!base_expr) {
    for (auto& check : result->CaseChecksMutable()) {
      check.when_expr = BoundCastExpression::AddCastToType(
        input.context, std::move(check.when_expr), LogicalType::BOOLEAN);
    }
    return std::move(result);
  }
  return ComputeOnce(
    input.context, std::move(base_expr), [&](const Expression& key) {
      for (auto& check : result->CaseChecksMutable()) {
        auto max_type = LogicalType::MaxLogicalType(
          input.context, key.GetReturnType(), check.when_expr->GetReturnType());
        check.when_expr = BoundComparisonExpression::Create(
          ExpressionType::COMPARE_EQUAL, key.Copy(),
          BoundCastExpression::AddCastToType(
            input.context, std::move(check.when_expr), max_type));
      }
      return std::move(result);
    });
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
       SwitchBind<1>},
      {{{"key", key_type},
        {"map", LogicalType::MAP(key_type, val_type)},
        {"value", val_type}},
       SwitchBind<1>},
      {{{"map", LogicalType::MAP(key_type, val_type)}, {"value", val_type}},
       SwitchBind<0>},
      {{{"map", LogicalType::MAP(key_type, val_type)}}, SwitchBind<0>}};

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
