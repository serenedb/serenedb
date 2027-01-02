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

#include <limits>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/random/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("SETSEED accepts seed values between -1.0 and 1.0, inclusive"));
    }
    auto norm_seed =
      LossyNumericCast<uint32_t>((input_seeds[i] + 1.0) * half_max);
    sdb::ConnectionContext::Get(info.context).random_engine.SetSeed(norm_seed);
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
