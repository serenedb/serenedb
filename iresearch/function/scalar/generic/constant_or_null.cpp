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

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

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

static void ConstantOrNullFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ConstantOrNullBindData>(*func_expr.BindInfo());
  result.Reference(info.value, count_t(args.size()));
  for (idx_t idx = 1; idx < args.ColumnCount(); idx++) {
    switch (args.data[idx].GetVectorType()) {
      case VectorType::FLAT_VECTOR: {
        auto& input_mask = FlatVector::ValidityMutable(args.data[idx]);
        if (input_mask.CanHaveNull()) {
          // there are null values: need to merge them into the result
          result.Flatten();
          auto& result_mask = FlatVector::ValidityMutable(result);
          result_mask.EnsureWritable();
          result_mask.Combine(input_mask, args.size());
        }
        break;
      }
      case VectorType::CONSTANT_VECTOR: {
        if (ConstantVector::IsNull(args.data[idx])) {
          // input is constant null, return constant null
          auto& result_mask = ConstantVector::Validity(result);
          auto& input_mask = ConstantVector::Validity(args.data[idx]);
          result_mask.Initialize(input_mask);
          ConstantVector::SetNull(result, count_t(args.size()));
          return;
        }
        break;
      }
      default: {
        auto entries = args.data[idx].Validity();
        if (entries.CanHaveNull()) {
          result.Flatten();
          auto& result_mask = FlatVector::ValidityMutable(result);
          for (idx_t i = 0; i < args.size(); i++) {
            if (!entries.IsValid(i)) {
              result_mask.SetInvalid(i);
            }
          }
        }
        break;
      }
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
  if (BooleanValue::Get(value)) {
    return can_have_null ? FilterPropagateResult::FILTER_TRUE_OR_NULL
                         : FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
  return can_have_null ? FilterPropagateResult::FILTER_FALSE_OR_NULL
                       : FilterPropagateResult::FILTER_ALWAYS_FALSE;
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
