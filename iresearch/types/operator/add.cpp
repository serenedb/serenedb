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

#include "iresearch/types/operator/add.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void DecimalAddOverflowCheck::ThrowOverflow(int64_t left, int64_t right) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("Overflow in addition of DECIMAL(18) (", left, " + ", right,
            "). You might want to add an explicit cast to a bigger decimal."));
}

void DecimalAddOverflowCheck::ThrowOverflow(hugeint_t left, hugeint_t right) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("Overflow in addition of DECIMAL(38) (", left, " + ", right, ");"));
}

}  // namespace duckdb
