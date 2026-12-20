//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/collation_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"

namespace duckdb {

enum class CollationType { ALL_COLLATIONS, COMBINABLE_COLLATIONS, EQUALITY_COLLATIONS, SORT_KEY_COLLATIONS };

} // namespace duckdb
