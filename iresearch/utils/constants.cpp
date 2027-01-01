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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

const column_t COLUMN_IDENTIFIER_ROW_ID = UINT64_C(18446744073709551615);
const column_t COLUMN_IDENTIFIER_EMPTY = UINT64_C(18446744073709551614);
const column_t COLUMN_IDENTIFIER_ROW_NUMBER = UINT64_C(18446744073709551613);
const column_t COLUMN_IDENTIFIER_TABLE_OID = UINT64_C(18446744073709551612);
const column_t COLUMN_IDENTIFIER_CTID = UINT64_C(18446744073709551611);
const column_t COLUMN_IDENTIFIER_XMIN = UINT64_C(18446744073709551610);
const column_t COLUMN_IDENTIFIER_XMAX = UINT64_C(18446744073709551609);
const column_t COLUMN_IDENTIFIER_CMIN = UINT64_C(18446744073709551608);
const column_t COLUMN_IDENTIFIER_CMAX = UINT64_C(18446744073709551607);
const column_t VIRTUAL_COLUMN_START = UINT64_C(9223372036854775808);  // 2^63

bool IsVirtualColumn(column_t column_id) {
  return column_id >= VIRTUAL_COLUMN_START;
}

}  // namespace duckdb
