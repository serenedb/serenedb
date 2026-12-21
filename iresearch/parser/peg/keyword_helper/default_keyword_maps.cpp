#include "iresearch/parser/peg/keyword_helper/default_keyword_maps.hpp"
#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

static constexpr keyword_categories_t KEYWORD_UNRESERVED = keyword_categories_t::CreateCategory(0);
static constexpr keyword_categories_t KEYWORD_RESERVED = keyword_categories_t::CreateCategory(1);
static constexpr keyword_categories_t KEYWORD_TYPE_FUNC = keyword_categories_t::CreateCategory(2);
static constexpr keyword_categories_t KEYWORD_COL_NAME = keyword_categories_t::CreateCategory(3);
static constexpr keyword_categories_t KEYWORD_TYPE_NAME = keyword_categories_t::CreateCategory(4);
static constexpr keyword_categories_t KEYWORD_BARE_LABEL = keyword_categories_t::CreateCategory(5);

keyword_categories_t DefaultKeywordMaps::GetIdentifierMask(SuggestionState type) {
	switch (type) {
	case SuggestionState::SUGGEST_BARE_LABEL:
		return KEYWORD_BARE_LABEL;
	case SuggestionState::SUGGEST_TYPE_NAME:
		return KEYWORD_UNRESERVED | KEYWORD_TYPE_NAME;
	case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
	case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
		return KEYWORD_UNRESERVED | KEYWORD_TYPE_FUNC;
	default:
		return KEYWORD_UNRESERVED | KEYWORD_COL_NAME;
	}
}

KeywordCategory DefaultKeywordMaps::GetKeywordCategory(LiteralInfo info) {
	auto categories = GetKeywordCategories(info);
	if (categories.empty()) {
		return KeywordCategory::KEYWORD_NONE;
	}
	return categories[0];
}

std::vector<KeywordCategory> DefaultKeywordMaps::GetKeywordCategories(LiteralInfo info) {
	std::vector<KeywordCategory> result;
	if (info.HasAnyFlags(KEYWORD_RESERVED)) {
		result.push_back(KeywordCategory::KEYWORD_RESERVED);
	}
	if (info.HasAnyFlags(KEYWORD_UNRESERVED)) {
		result.push_back(KeywordCategory::KEYWORD_UNRESERVED);
	}
	if (info.HasAnyFlags(KEYWORD_TYPE_FUNC)) {
		result.push_back(KeywordCategory::KEYWORD_TYPE_FUNC);
	}
	if (info.HasAnyFlags(KEYWORD_COL_NAME)) {
		result.push_back(KeywordCategory::KEYWORD_COL_NAME);
	}
	if (info.HasAnyFlags(KEYWORD_TYPE_NAME)) {
		result.push_back(KeywordCategory::KEYWORD_TYPE_NAME);
	}
	return result;
}

case_insensitive_map_t<LiteralInfo> DefaultKeywordMaps::ToLiteralMap() const {
	case_insensitive_map_t<LiteralInfo> result;
	result.reserve(reserved_keyword_map.size() + unreserved_keyword_map.size() + colname_keyword_map.size() +
	               typefunc_keyword_map.size() + typename_keyword_map.size());
	auto add_keywords = [&](const case_insensitive_set_t &words, keyword_categories_t category) {
		for (auto &word : words) {
			result[word].AddCategories(category);
		}
	};
	add_keywords(reserved_keyword_map, KEYWORD_RESERVED);
	add_keywords(unreserved_keyword_map, KEYWORD_UNRESERVED);
	add_keywords(colname_keyword_map, KEYWORD_COL_NAME);
	add_keywords(typefunc_keyword_map, KEYWORD_TYPE_FUNC);
	add_keywords(typename_keyword_map, KEYWORD_TYPE_NAME);
	add_keywords(bare_label_keyword_map, KEYWORD_BARE_LABEL);
	return result;
}

std::vector<ParserKeyword> DefaultKeywordMaps::ToList() const {
	std::vector<ParserKeyword> result;
	for (auto &kw : reserved_keyword_map) {
		result.push_back({kw, "reserved"});
	}
	for (auto &kw : unreserved_keyword_map) {
		result.push_back({kw, "unreserved"});
	}
	for (auto &kw : typefunc_keyword_map) {
		result.push_back({kw, "type_function"});
	}
	for (auto &kw : colname_keyword_map) {
		result.push_back({kw, "column_name"});
	}
	return result;
}

} // namespace duckdb
