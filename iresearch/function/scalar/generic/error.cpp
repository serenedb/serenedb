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

#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

void ThrowSecondSubqueryRow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
                  ERR_MSG("More than one row returned by a subquery used as an "
                          "expression - scalar subqueries can "
                          "only return a single row."));
}

namespace {

void SecondSubqueryRowFunction(DataChunk&, ExpressionState&, Vector&) {
  ThrowSecondSubqueryRow();
}

static void ErrorFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  for (auto entry : args.data[0].Values<string_t>()) {
    if (!entry.IsValid()) {
      FlatVector::SetNull(result, entry.GetIndex(), true);
      continue;
    }
    throw InvalidInputException(entry.GetValue().AsView());
  }
}

}  // namespace

ScalarFunction ErrorFun::GetFunction() {
  auto fun = ScalarFunction("error", {}, LogicalType::SQLNULL, ErrorFunction);
  fun.GetSignature().AddParameter("message", LogicalType::VARCHAR);
  // Set the function with side effects to avoid the optimization.
  fun.SetVolatile();
  fun.SetFallible();
  return fun;
}

ScalarFunction SecondSubqueryRowFun::GetFunction() {
  ScalarFunction fun(Name, {}, LogicalType::SQLNULL, SecondSubqueryRowFunction);
  fun.SetVolatile();
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
