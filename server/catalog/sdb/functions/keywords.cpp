#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/parser/parser.hpp"

namespace duckdb {
namespace {

constexpr std::tuple KEYWORD_COLUMNS {
    Col {"keyword_name", &ParserKeyword::name},
    Col {"keyword_category", &ParserKeyword::category},
};

ListedRows<ParserKeyword> ListKeywords(ClientContext &, TableFunctionInitInput &) {
	return Parser::KeywordList();
}

} // namespace

void DuckDBKeywordsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<KEYWORD_COLUMNS, ListKeywords>("sdb_keywords"));
}

} // namespace duckdb
