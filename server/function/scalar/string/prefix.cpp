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

#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

ScalarFunction PrefixFun::GetFunction() {
  ScalarFunction function(
    "prefix", {}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool,
                                   StartsWithOperator>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  function.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  function.SetFilterPruneCallback(PrefixFilterPrune);
  return function;
}

}  // namespace duckdb
