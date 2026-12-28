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

namespace duckdb {

void DecimalAddOverflowCheck::ThrowOverflow(hugeint_t left, hugeint_t right) {
  throw OutOfRangeException("Overflow in addition of DECIMAL(38) (%s + %s);",
                            left.ToString(), right.ToString());
}

}  // namespace duckdb
