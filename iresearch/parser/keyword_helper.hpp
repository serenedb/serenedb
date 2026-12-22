//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/keyword_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/simplified_token.hpp"

namespace duckdb {

class KeywordHelper {
public:
	static KeywordCategory KeywordCategoryType(std::string_view text);
};

} // namespace duckdb
