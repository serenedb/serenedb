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

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct ConstantOrNullBindData : public FunctionData {
  explicit ConstantOrNullBindData(Value val) : value(std::move(val)) {}

  Value value;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ConstantOrNullBindData>(value);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ConstantOrNullBindData>(other_p);
    return value == other.value;
  }
};

void ConstantOrNullFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ConstantOrNullBindData>(*func_expr.BindInfo());
  result.Reference(info.value, count_t(args.size()));
  for (idx_t idx = 1; idx < args.ColumnCount(); idx++) {
    const auto& arg = args.data[idx];
    if (arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(arg)) {
        // input is constant null, return constant null
        ConstantVector::Validity(result).Initialize(
          ConstantVector::Validity(arg));
        ConstantVector::SetNull(result, count_t(args.size()));
        return;
      }
    } else if (arg.Validity().CanHaveNull()) {
      // there are null values: need to merge them into the result
      result.Flatten();
      auto& valid = FlatVector::ValidityMutable(result);
      valid.Combine(arg, args.size());
      FlatVector::SetChildNulls(result, valid, args.size());
    }
  }
}

std::unique_ptr<FunctionData> ConstantOrNullBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& function = input.GetBoundFunction();

  auto value = input.GetConstant(0);
  D_ASSERT(arguments.size() >= 2);
  function.SetReturnType(arguments[0]->GetReturnType());
  return std::make_unique<ConstantOrNullBindData>(std::move(value));
}

FilterPropagateResult ConstantOrNullFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  auto& value = downCast<ConstantOrNullBindData>(*input.bind_data).value;
  if (value.type().id() != LogicalTypeId::BOOLEAN || value.IsNull()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  bool can_have_null = false;
  for (idx_t i = 1; i < input.child_stats.size(); i++) {
    auto stats = input.ChildStats(i);
    can_have_null |= !stats || stats->CanHaveNull();
  }
  return BooleanValue::Get(value) ? TrueUnlessNull(can_have_null)
                                  : FalseUnlessNull(can_have_null);
}

}  // namespace

bool ConstantOrNull::IsConstantOrNull(BoundFunctionExpression& expr,
                                      const Value& val) {
  if (expr.Function().GetName() != "constant_or_null") {
    return false;
  }
  D_ASSERT(expr.BindInfo());
  auto& bind_data = downCast<ConstantOrNullBindData>(*expr.BindInfo());
  D_ASSERT(bind_data.value.type() == val.type());
  return bind_data.value == val;
}

ScalarFunction ConstantOrNullFun::GetFunction() {
  auto fun = ScalarFunction("constant_or_null", {}, LogicalType::ANY,
                            ConstantOrNullFunction);
  fun.GetSignature()
    .AddParameter("arg1", LogicalType::ANY)
    .AddParameter("arg2", LogicalType::ANY);
  fun.SetBindCallback(ConstantOrNullBind);
  fun.SetFilterPruneCallback(ConstantOrNullFilterPrune);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  return fun;
}

}  // namespace duckdb
