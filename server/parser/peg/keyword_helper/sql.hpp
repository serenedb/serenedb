#pragma once

#include "server/parser/peg/keyword_helper/keyword_helper.hpp"
#include "server/parser/peg/keyword_helper/default_keyword_maps.hpp"

namespace duckdb {

class DuckDBKeywordHelper : public PEGKeywordHelper {
private:
	DuckDBKeywordHelper();

public:
	static const DuckDBKeywordHelper &Instance();

public:
	keyword_categories_t GetIdentifierMask(SuggestionState type) const override;
	KeywordCategory GetKeywordCategory(std::string_view text) const;
	std::vector<ParserKeyword> KeywordList() const override;
	const GrammarLiteralTable &GetLiteralTable() const override {
		return literal_table;
	}

private:
	static DefaultKeywordMaps InitializeKeywordMaps();

private:
	DefaultKeywordMaps keyword_maps;
	GrammarLiteralTable literal_table;
};

} // namespace duckdb
