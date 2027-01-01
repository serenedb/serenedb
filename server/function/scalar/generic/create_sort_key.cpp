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
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct SortKeyBindData final : FunctionData {
  std::vector<OrderModifiers> modifiers;

  bool Equals(const FunctionData& other) const final {
    return modifiers == downCast<SortKeyBindData>(other).modifiers;
  }
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<SortKeyBindData>(*this);
  }
};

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
  result->modifiers.reserve(arguments.size() / 2);
  bool all_constant = true;
  idx_t constant_size = 0;
  for (idx_t i = 0; i < arguments.size(); i += 2) {
    result->modifiers.push_back(
      OrderModifiers::Parse(input.GetNonNullConstant(i + 1).ToString()));
    const auto width = CreateSortKeyHelpers::FixedWidth(
      arguments[i]->GetReturnType().InternalType());
    all_constant &= width != 0;
    constant_size += width;
  }
  const bool fits_bigint = all_constant && constant_size <= sizeof(int64_t);
  function.SetReturnType(fits_bigint ? LogicalType::BIGINT : LogicalType::BLOB);
  return result;
}

void CreateSortKeyFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& bind_data = downCast<SortKeyBindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  CreateSortKeyHelpers::CreateSortKeyOfArguments(args, bind_data.modifiers,
                                                 result);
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
