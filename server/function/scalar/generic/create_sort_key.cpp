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

#include "iresearch/vector/operations/create_sort_key.hpp"

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct SortKeyBindData : public FunctionData {
  std::vector<OrderModifiers> modifiers;
  bool all_constant = false;

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<SortKeyBindData>(other_p);
    return modifiers == other.modifiers && all_constant == other.all_constant;
  }
  std::unique_ptr<FunctionData> Copy() const override {
    auto result = std::make_unique<SortKeyBindData>();
    result->modifiers = modifiers;
    result->all_constant = all_constant;
    return std::move(result);
  }
};

void AccumulateSortKeyWidth(const LogicalType& type, bool& all_constant,
                            idx_t& constant_size) {
  const auto physical_type = type.InternalType();
  if (!TypeIsConstantSize(physical_type)) {
    all_constant = false;
    return;
  }
  // we always add one byte for the validity
  constant_size += GetTypeIdSize(physical_type) + 1;
}

std::unique_ptr<FunctionData> CreateSortKeyBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& function = input.GetBoundFunction();

  if (arguments.size() % 2 != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("Arguments to create_sort_key must be [key1, "
                            "sort_specifier1, key2, sort_specifier2, ...]"));
  }
  auto result = std::make_unique<SortKeyBindData>();
  for (idx_t i = 1; i < arguments.size(); i += 2) {
    auto sort_specifier = input.GetNonNullConstant(i);
    auto sort_specifier_str = sort_specifier.ToString();
    result->modifiers.push_back(OrderModifiers::Parse(sort_specifier_str));
  }
  // check if all types are constant
  bool all_constant = true;
  idx_t constant_size = 0;
  for (idx_t i = 0; i < arguments.size(); i += 2) {
    AccumulateSortKeyWidth(arguments[i]->GetReturnType(), all_constant,
                           constant_size);
  }
  const bool fits_bigint = all_constant && constant_size <= sizeof(int64_t);
  function.SetReturnType(fits_bigint ? LogicalType::BIGINT : LogicalType::BLOB);
  result->all_constant = all_constant;
  return std::move(result);
}

void CreateSortKeyFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& bind_data = downCast<SortKeyBindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  CreateSortKeyHelpers::CreateSortKeyOfArguments(
    args, bind_data.modifiers, bind_data.all_constant, result);
}

std::unique_ptr<BaseStatistics> SortKeyIsNeverNull(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto result = BaseStatistics::CreateUnknown(input.expr.GetReturnType());
  result.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
  return result.ToUnique();
}

}  // namespace

ScalarFunction CreateSortKeyFun::GetFunction() {
  ScalarFunction sort_key_function("create_sort_key", {LogicalType::ANY},
                                   LogicalType::ANY, CreateSortKeyFunction,
                                   CreateSortKeyBind);
  sort_key_function.GetSignature().GetParameter(0).SetName("key1");
  sort_key_function.GetSignature().AddArgs("args", LogicalType::ANY);
  sort_key_function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  sort_key_function.SetStatisticsCallback(SortKeyIsNeverNull);
  return sort_key_function;
}

}  // namespace duckdb
