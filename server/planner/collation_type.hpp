//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/collation_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"

namespace duckdb {

enum class CollationType { ALL_COLLATIONS, COMBINABLE_COLLATIONS, EQUALITY_COLLATIONS };

} // namespace duckdb
