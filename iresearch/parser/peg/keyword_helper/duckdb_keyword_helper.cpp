#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"

namespace duckdb {

DuckDBKeywordHelper::DuckDBKeywordHelper()
    : keyword_maps(InitializeKeywordMaps()),
      literal_table(ParsedGrammar::CreateDefault(), keyword_maps.ToLiteralMap()) {
}

const DuckDBKeywordHelper &DuckDBKeywordHelper::Instance() {
	static DuckDBKeywordHelper instance;
	return instance;
}

keyword_categories_t DuckDBKeywordHelper::GetIdentifierMask(SuggestionState type) const {
	return DefaultKeywordMaps::GetIdentifierMask(type);
}

KeywordCategory DuckDBKeywordHelper::GetKeywordCategory(std::string_view text) const {
	return DefaultKeywordMaps::GetKeywordCategory(LookupKeyword(text));
}

std::vector<ParserKeyword> DuckDBKeywordHelper::KeywordList() const {
	return keyword_maps.ToList();
}

} // namespace duckdb
