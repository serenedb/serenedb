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
	//! Returns true if the given text matches a keyword of the parser
	static bool IsKeyword(std::string_view text, KeywordCategory category = KeywordCategory::KEYWORD_NONE);

	static KeywordCategory KeywordCategoryType(std::string_view text);

	//! Returns true if the given string needs to be quoted when written as an identifier
	static bool RequiresQuotes(std::string_view text, bool allow_caps = true);

	static std::string WriteQuotedAndEscaped(std::string_view text, char quote);
	static void AppendQuotedAndEscaped(std::string *out, std::string_view text, char quote);
};

} // namespace duckdb
