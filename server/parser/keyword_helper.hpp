//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/keyword_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/types/identifier.hpp"
#include "server/parser/simplified_token.hpp"

namespace duckdb {

class KeywordHelper {
public:
	static KeywordCategory KeywordCategoryType(std::string_view text);
};

} // namespace duckdb
