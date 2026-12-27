////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <cmath>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/scalar/generic/functions.hpp"

namespace duckdb {
namespace {

void EdgeCostFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto writer = FlatVector::Writer<double>(result, args.size());
  for (const auto entry : args.data[0].Values<double>()) {
    if (!entry.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("the cost of an edge must not be null"));
    }
    const auto cost = entry.GetValue();
    if (!std::isfinite(cost)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("the cost of an edge must be finite"));
    }
    if (cost < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("the cost of an edge must not be negative"),
                      ERR_DETAIL("The cost is ", cost, "."));
    }
    writer.WriteValue(cost);
  }
}

}  // namespace

ScalarFunction EdgeCostFun::GetFunction() {
  ScalarFunction function{Name, {}, LogicalType::DOUBLE, EdgeCostFunction};
  function.GetSignature().AddParameter("cost", LogicalType::DOUBLE);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
