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

#include "server/function/aggregate/regression/regr_count.hpp"

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/regression/functions.hpp"
#include "server/function/set.hpp"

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
