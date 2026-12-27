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

#include <absl/strings/str_cat.h>

#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/filter/table_filter_function_helpers.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/filter/zonemap_checker.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

DynamicFilterData::DynamicFilterData(ExpressionType comparison_type_p,
                                     LogicalType type_p)
  : comparison_type(comparison_type_p), type(std::move(type_p)) {}

void DynamicFilterData::SetValue(Value val) {
  if (val.IsNull()) {
    return;
  }
  D_ASSERT(val.type() == type);
  const auto keeps_smaller =
    comparison_type == ExpressionType::COMPARE_LESSTHAN ||
    comparison_type == ExpressionType::COMPARE_LESSTHANOREQUALTO;
  constant.SetIf(std::move(val), [&](const Value& value, const Value& current) {
    return keeps_smaller ? ValueOperations::LessThan(value, current)
                         : ValueOperations::GreaterThan(value, current);
  });
}

void DynamicFilterData::Reset() { constant.Reset(); }

DynamicFilterFunctionData::DynamicFilterFunctionData(
  std::shared_ptr<DynamicFilterData> filter_data_p)
  : filter_data(std::move(filter_data_p)) {}

std::unique_ptr<FunctionData> DynamicFilterFunctionData::Copy() const {
  return std::make_unique<DynamicFilterFunctionData>(filter_data);
}

bool DynamicFilterFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<DynamicFilterFunctionData>(other_p);
  return filter_data.get() == other.filter_data.get();
}

struct DynamicFilterLocalState : public FunctionLocalState {
  irs::Published<Value>::Reader newest;
  std::unique_ptr<Vector> constant;
};

static std::unique_ptr<FunctionLocalState> DynamicFilterInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<DynamicFilterLocalState>();
}

static RowMask MatchDynamicFilter(DataChunk& args, ExpressionState& state) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& func_data = downCast<DynamicFilterFunctionData>(*func_expr.BindInfo());
  const auto count = args.size();
  if (!func_data.filter_data) {
    return RowMask(count, true);
  }

  auto& filter_data = *func_data.filter_data;
  auto& input = args.data[0];
  DynamicFilterLocalState call_state;
  auto local_state_ptr = ExecuteFunctionState::GetFunctionState(state);
  auto& local = local_state_ptr
                  ? downCast<DynamicFilterLocalState>(*local_state_ptr)
                  : call_state;
  if (local.newest.TryRefresh(filter_data.Constant())) {
    local.constant.reset();
    if (local.newest && local.newest->type() == input.GetType()) {
      local.constant = std::make_unique<Vector>(*local.newest, count_t(count));
    }
  }
  if (!local.constant) {
    return RowMask(count, true);
  }
  FlatVector::SetSize(*local.constant, count);
  return VectorOperations::Match(filter_data.comparison_type, input,
                                 *local.constant, count);
}

ScalarFunction DynamicFilterScalarFun::GetFunction(
  const LogicalType& input_type) {
  ScalarFunction func(NAME, {input_type}, LogicalType::BOOLEAN, nullptr,
                      TableFilterFunctions::Bind);
  func.GetSignature().GetParameter(0).SetName("col");
  func.SetInitStateCallback(DynamicFilterInitLocalState);
  func.SetMatchCallback(MatchDynamicFilter);
  func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  func.SetFilterPruneCallback(DynamicFilterScalarFun::FilterPrune);
  func.SetSerializeCallback(TableFilterFunctionSerialize);
  func.SetToStringCallback(TableFilterFunctionToString);
  return func;
}

FilterPropagateResult DynamicFilterScalarFun::FilterPrune(
  const FunctionStatisticsPruneInput& input) {
  if (!input.bind_data) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& data = downCast<DynamicFilterFunctionData>(*input.bind_data);
  if (!data.filter_data) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto constant = data.filter_data->Constant().Newest();
  if (!constant) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto column_stats = input.ChildStats(0);
  if (!column_stats || column_stats->GetType() != constant->type()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return ZonemapChecker::CompileComparison(data.filter_data->comparison_type,
                                           *constant)
    ->Check(*column_stats, nullptr);
}

std::string DynamicFilterScalarFun::ToString(
  const std::string& column_name,
  optional_ptr<const DynamicFilterData> filter_data) {
  if (filter_data) {
    // The comparison operator is fixed at plan time; the bound (?) is filled in
    // at runtime.
    return absl::StrCat("Dynamic Filter (", column_name, " ",
                        ExpressionTypeToOperator(filter_data->comparison_type),
                        " ?)");
  }
  return "Dynamic Filter";
}

ScalarFunction TableFilterDynamicFun::GetFunction() {
  return DynamicFilterScalarFun::GetFunction(LogicalType::ANY);
}

}  // namespace duckdb
