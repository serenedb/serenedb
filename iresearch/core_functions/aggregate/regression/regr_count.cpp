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

#include "iresearch/core_functions/aggregate/regression/regr_count.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

AggregateFunction RegrCountFun::GetFunction() {
  auto regr_count =
    AggregateFunction::BinaryAggregate<uint64_t, double, double, uint32_t,
                                       RegrCountFunction>(
      LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::UINTEGER);
  regr_count.GetSignature().GetParameter(0).SetName("y");
  regr_count.GetSignature().GetParameter(1).SetName("x");
  regr_count.SetName("regr_count");
  regr_count.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return regr_count;
}

}  // namespace duckdb
