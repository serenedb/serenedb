#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"

namespace duckdb {

namespace {

[[maybe_unused]] const auto keywords_need_quotes = SQLIdentifier::is_keyword = [](std::string_view text) {
	return KeywordHelper::KeywordCategoryType(text) != KeywordCategory::KEYWORD_NONE;
};

} // namespace

KeywordCategory KeywordHelper::KeywordCategoryType(std::string_view text) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text);
}

} // namespace duckdb
