#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {

struct DuckDBKeywordsData : public GlobalTableFunctionState {
	DuckDBKeywordsData() : offset(0) {
	}

	std::vector<ParserKeyword> entries;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBKeywordsBind(ClientContext &context, TableFunctionBindInput &input,
                                                   std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("keyword_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("keyword_category");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBKeywordsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBKeywordsData>();
	result->entries = Parser::KeywordList();
	return std::move(result);
}

void DuckDBKeywordsFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBKeywordsData>();
	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}
	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;

	// keyword_name, VARCHAR
	auto &keyword_name = output.data[0];
	// keyword_category, VARCHAR
	auto &keyword_category = output.data[1];

	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[data.offset++];

		keyword_name.Append(Value(entry.name));
		keyword_category.Append(Value(entry.category));

		count++;
	}
}

void DuckDBKeywordsFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction duckdb_keywords(set.SystemObjectName("keywords"), {}, DuckDBKeywordsFunction, DuckDBKeywordsBind,
	                              DuckDBKeywordsInit);
	set.AddFunction(duckdb_keywords);
}

} // namespace duckdb
