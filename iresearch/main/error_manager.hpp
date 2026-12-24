//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/error_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include <string_view>

namespace duckdb {

class ErrorManager {
public:
	DUCKDB_API static InvalidInputException InvalidUnicodeError(std::string_view input, std::string_view context);
};

} // namespace duckdb
