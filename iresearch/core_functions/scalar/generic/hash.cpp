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

#include "iresearch/core_functions/scalar/generic_functions.hpp"

namespace duckdb {

static void HashFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  args.Hash(result);
}

ScalarFunction HashFun::GetFunction() {
  auto hash_fun = ScalarFunction({}, LogicalType::HASH, HashFunction);
  hash_fun.GetSignature().AddParameter("value", LogicalType::ANY);
  hash_fun.GetSignature().AddArgs("args", LogicalType::ANY);
  hash_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return hash_fun;
}

}  // namespace duckdb
