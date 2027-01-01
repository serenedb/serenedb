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

#include "iresearch/types/operator/subtract.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void SubtractOperator::ThrowInfiniteDates() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("cannot subtract infinite dates"));
}

void DecimalSubtractOverflowCheck::ThrowOverflow(int64_t left, int64_t right) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("Overflow in subtract of DECIMAL(18) (", left, " - ", right,
            "). You might want to add an explicit cast to a bigger decimal."));
}

void DecimalSubtractOverflowCheck::ThrowOverflow(hugeint_t left,
                                                 hugeint_t right) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("Overflow in subtract of DECIMAL(38) (", left, " - ", right, ");"));
}

}  // namespace duckdb
