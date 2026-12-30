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

ScalarFunction StartsWithOperatorFun::GetFunction() {
  ScalarFunction starts_with(
    {}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool,
                                   StartsWithOperator>);
  starts_with.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  starts_with.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  starts_with.SetFilterPruneCallback(PrefixFilterPrune);
  return starts_with;
}

}  // namespace duckdb
