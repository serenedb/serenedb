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

#include <limits>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/random_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct SetseedBindData : public FunctionData {
  //! The client context for the function call
  ClientContext& context;

  explicit SetseedBindData(ClientContext& context) : context(context) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<SetseedBindData>(context);
  }

  bool Equals(const FunctionData& other_p) const override { return true; }
};

void SetSeedFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<SetseedBindData>(*func_expr.BindInfo());
  auto& input = args.data[0];
  input.Flatten();

  auto input_seeds = FlatVector::GetData<double>(input);
  uint32_t half_max = std::numeric_limits<uint32_t>::max() / 2;

  for (idx_t i = 0; i < args.size(); i++) {
    if (input_seeds[i] < -1.0 || input_seeds[i] > 1.0 ||
        Value::IsNan(input_seeds[i])) {
      throw InvalidInputException(
        "SETSEED accepts seed values between -1.0 and 1.0, inclusive");
    }
    auto norm_seed =
      LossyNumericCast<uint32_t>((input_seeds[i] + 1.0) * half_max);
    info.context.random_engine.SetSeed(norm_seed);
  }

  ConstantVector::SetNull(result, count_t(args.size()));
}

std::unique_ptr<FunctionData> SetSeedBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  return std::make_unique<SetseedBindData>(context);
}

}  // namespace

ScalarFunction SetseedFun::GetFunction() {
  ScalarFunction setseed("setseed", {}, LogicalType::SQLNULL, SetSeedFunction,
                         SetSeedBind);
  setseed.GetSignature().AddParameter("seed", LogicalType::DOUBLE);
  setseed.SetVolatile();
  setseed.SetFallible();
  setseed.SetRequiresOrderedExecution(true);
  setseed.SetParallelUnsafe(true);
  return setseed;
}

}  // namespace duckdb
