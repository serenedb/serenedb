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

#include "iresearch/common/constants.hpp"

#include "iresearch/common/vector_size.hpp"

#include <limits>

namespace duckdb {

constexpr const idx_t DConstants::INVALID_INDEX;
const row_t MAX_ROW_ID = 36028797018960000ULL;       // 2^55
const row_t MAX_ROW_ID_LOCAL = 72057594037920000ULL; // 2^56
const column_t COLUMN_IDENTIFIER_ROW_ID = UINT64_C(18446744073709551615);
const column_t COLUMN_IDENTIFIER_EMPTY = UINT64_C(18446744073709551614);
const column_t COLUMN_IDENTIFIER_ROW_NUMBER = UINT64_C(18446744073709551613);
const column_t COLUMN_IDENTIFIER_TABLE_OID = UINT64_C(18446744073709551612);
const column_t COLUMN_IDENTIFIER_CTID = UINT64_C(18446744073709551611);
const column_t COLUMN_IDENTIFIER_XMIN = UINT64_C(18446744073709551610);
const column_t COLUMN_IDENTIFIER_XMAX = UINT64_C(18446744073709551609);
const column_t COLUMN_IDENTIFIER_CMIN = UINT64_C(18446744073709551608);
const column_t COLUMN_IDENTIFIER_CMAX = UINT64_C(18446744073709551607);
const column_t VIRTUAL_COLUMN_START = UINT64_C(9223372036854775808); // 2^63

const transaction_t SYSTEM_TRANSACTION_TIMESTAMP = 1;
const transaction_t TRANSACTION_ID_START = 4611686018427388000ULL;                  // 2^62
const transaction_t MAX_COMMIT_ID = TRANSACTION_ID_START - 1;                       // 2^62 - 1
const transaction_t MAX_TRANSACTION_ID = std::numeric_limits<transaction_t>::max(); // 2^63
const transaction_t NOT_DELETED_ID = std::numeric_limits<transaction_t>::max() - 1; // 2^64 - 1
const transaction_t MAXIMUM_QUERY_ID = std::numeric_limits<transaction_t>::max();   // 2^64

bool IsVirtualColumn(column_t column_id) {
	return column_id >= VIRTUAL_COLUMN_START;
}

} // namespace duckdb
