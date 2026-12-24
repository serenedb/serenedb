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

#include "catalog/transaction.h"
#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {
namespace {

template<auto Number>
void SessionNumber(DataChunk& args, ExpressionState& state, Vector& result) {
  result.Reference(Value::UBIGINT(Number(state.GetContext())),
                   count_t(args.size()));
}

template<auto Number>
ScalarFunction MakeSessionNumber() {
  ScalarFunction function{{}, LogicalType::UBIGINT, SessionNumber<Number>};
  function.SetVolatile();
  return function;
}

}  // namespace

ScalarFunction CurrentConnectionId::GetFunction() {
  return MakeSessionNumber<[](ClientContext& context) {
    return context.GetConnectionId();
  }>();
}

ScalarFunction CurrentTransactionId::GetFunction() {
  return MakeSessionNumber<[](ClientContext& context) {
    return context.Transaction().Id();
  }>();
}

ScalarFunction CurrentQueryId::GetFunction() {
  return MakeSessionNumber<[](ClientContext& context) {
    return context.CurrentQueryNumber();
  }>();
}

}  // namespace duckdb
