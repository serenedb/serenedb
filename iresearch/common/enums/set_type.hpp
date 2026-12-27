//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/set_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

namespace duckdb {

enum class SetType : uint8_t { SET = 0, RESET = 1, TRANSACTION = 2 };

} // namespace duckdb
