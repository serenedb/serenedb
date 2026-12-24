//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/keyword_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/parser/peg/grammar_literal_table.hpp"
#include "iresearch/parser/simplified_token.hpp"
#include "iresearch/parser/peg/literal_info.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

class GrammarLiteralTable;

enum class SuggestionState : uint8_t;

class PEGKeywordHelper {
public:
	virtual ~PEGKeywordHelper() = default;

public:
	LiteralInfo LookupKeyword(std::string_view text) const {
		return GetLiteralTable().Lookup(text);
	}
	bool IsKeyword(std::string_view text) const {
		return LookupKeyword(text).IsKeyword();
	}
	bool IsGrammarWord(std::string_view text) const {
		if (text.empty() || !(absl::ascii_isalpha(text[0]) || text[0] == '_')) {
			return false;
		}
		return LookupKeyword(text).LiteralId() != 0;
	}
	//! Opaque flags accepted in this identifier position, computed when creating a matcher.
	virtual keyword_categories_t GetIdentifierMask(SuggestionState type) const = 0;
	virtual std::vector<ParserKeyword> KeywordList() const = 0;
	//! Every helper provides an immutable table containing its literals and keyword flags.
	virtual const GrammarLiteralTable &GetLiteralTable() const = 0;
};

} // namespace duckdb
