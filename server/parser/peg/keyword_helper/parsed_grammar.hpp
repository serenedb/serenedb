#pragma once

#include "server/parser/peg/keyword_helper/keyword_helper.hpp"
#include "server/parser/peg/keyword_helper/default_keyword_maps.hpp"
#include "server/parser/peg/keyword_helper/grammar_literal_table.hpp"

namespace duckdb {

class ParsedGrammar;

class ParsedGrammarKeywordHelper : public PEGKeywordHelper {
public:
	explicit ParsedGrammarKeywordHelper(const ParsedGrammar &grammar);

public:
	keyword_categories_t GetIdentifierMask(SuggestionState type) const override;
	std::vector<ParserKeyword> KeywordList() const override;
	const GrammarLiteralTable &GetLiteralTable() const override {
		return literal_table;
	}

private:
	DefaultKeywordMaps keyword_maps;
	GrammarLiteralTable literal_table;
};

} // namespace duckdb
