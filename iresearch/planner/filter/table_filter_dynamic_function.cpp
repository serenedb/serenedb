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

#include "iresearch/common/operator/add.hpp"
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
                                     Value constant_p)
  : comparison_type(comparison_type_p), constant(std::move(constant_p)) {}

void DynamicFilterData::SetValue(Value val) {
  if (val.IsNull()) {
    return;
  }
  if (slack != 0) {
    auto bound = val.GetValue<timestamp_t>();
    if (Value::IsFinite(bound) &&
        !TryAddOperator::Operation(bound.value, slack, bound.value)) {
      return;
    }
    val = Value::TIMESTAMP(bound);
  }
  absl::MutexLock l(lock);
  constant = std::move(val);
  version.store(version.load(std::memory_order_relaxed) + 1,
                std::memory_order_release);
}

void DynamicFilterData::Reset() {
  absl::MutexLock l(lock);
  version.store(0, std::memory_order_release);
}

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
  idx_t version = 0;
  std::unique_ptr<Vector> constant;
  SelectionVector result_sel;
};

static std::unique_ptr<FunctionLocalState> DynamicFilterInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<DynamicFilterLocalState>();
}

static idx_t SelectDynamicFilter(const Vector& input,
                                 ExpressionType comparison_type,
                                 const Vector& constant,
                                 SelectionVector& result_sel, idx_t count) {
  switch (comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
      return VectorOperations::Equals(input, constant, nullptr, count,
                                      &result_sel, nullptr);
    case ExpressionType::COMPARE_NOTEQUAL:
      return VectorOperations::NotEquals(input, constant, nullptr, count,
                                         &result_sel, nullptr);
    case ExpressionType::COMPARE_GREATERTHAN:
      return VectorOperations::GreaterThan(input, constant, nullptr, count,
                                           &result_sel, nullptr);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return VectorOperations::GreaterThanEquals(input, constant, nullptr,
                                                 count, &result_sel, nullptr);
    case ExpressionType::COMPARE_LESSTHAN:
      return VectorOperations::LessThan(input, constant, nullptr, count,
                                        &result_sel, nullptr);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return VectorOperations::LessThanEquals(input, constant, nullptr, count,
                                              &result_sel, nullptr);
    default:
      throw InternalException("Unknown comparison type for DynamicFilter: %s",
                              magic_enum::enum_name(comparison_type));
  }
}

static idx_t DynamicFilterSelect(DataChunk& args, ExpressionState& state,
                                 optional_ptr<const SelectionVector> sel,
                                 optional_ptr<SelectionVector> true_sel,
                                 optional_ptr<SelectionVector> false_sel) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& func_data = downCast<DynamicFilterFunctionData>(*func_expr.BindInfo());
  auto count = args.size();
  if (!func_data.filter_data) {
    return SetAllTrueSelection(count, sel, true_sel, false_sel);
  }

  auto& filter_data = *func_data.filter_data;
  auto& input = args.data[0];
  DynamicFilterLocalState call_state;
  auto local_state_ptr = ExecuteFunctionState::GetFunctionState(state);
  auto& local = local_state_ptr
                  ? downCast<DynamicFilterLocalState>(*local_state_ptr)
                  : call_state;
  if (filter_data.version.load(std::memory_order_acquire) != local.version) {
    Value constant;
    {
      absl::ReaderMutexLock lock(filter_data.lock);
      constant = filter_data.constant;
      local.version = filter_data.version.load(std::memory_order_relaxed);
    }
    local.constant.reset();
    if (local.version != 0 && constant.type() == input.GetType()) {
      local.constant = std::make_unique<Vector>(constant, count_t(count));
    }
  }
  if (!local.constant) {
    return SetAllTrueSelection(count, sel, true_sel, false_sel);
  }
  FlatVector::SetSize(*local.constant, count);

  auto& result_true_sel =
    GetFilterResultSelection(count, sel, true_sel, local.result_sel);
  const auto approved_count =
    SelectDynamicFilter(input, filter_data.comparison_type, *local.constant,
                        result_true_sel, count);
  return TranslateSelection(count, sel, result_true_sel, approved_count,
                            true_sel, false_sel);
}

ScalarFunction DynamicFilterScalarFun::GetFunction(
  const LogicalType& input_type) {
  ScalarFunction func(NAME, {input_type}, LogicalType::BOOLEAN, nullptr,
                      TableFilterFunctions::Bind);
  func.GetSignature().GetParameter(0).SetName("col");
  func.SetInitStateCallback(DynamicFilterInitLocalState);
  func.SetSelectCallback(DynamicFilterSelect);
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
  absl::ReaderMutexLock lock(data.filter_data->lock);
  if (data.filter_data->version.load(std::memory_order_relaxed) == 0) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto column_stats = input.ChildStats(0);
  if (!column_stats ||
      column_stats->GetType() != data.filter_data->constant.type()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return ZonemapChecker::CompileComparison(data.filter_data->comparison_type,
                                           data.filter_data->constant)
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
