#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {

struct DuckDBApproxDatabaseCountData : public GlobalTableFunctionState {
	DuckDBApproxDatabaseCountData() : count(0), finished(false) {
	}
	idx_t count;
	bool finished;
};

static std::unique_ptr<FunctionData> DuckDBApproxDatabaseCountBind(ClientContext &context, TableFunctionBindInput &input,
                                                              std::vector<LogicalType> &return_types,
                                                              std::vector<Identifier> &names) {
	names.emplace_back("approx_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBApproxDatabaseCountInit(ClientContext &context,
                                                                   TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBApproxDatabaseCountData>();
	result->count = DatabaseManager::Get(context).ApproxDatabaseCount();
	return std::move(result);
}

void DuckDBApproxDatabaseCountFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBApproxDatabaseCountData>();
	if (data.finished) {
		return;
	}
	output.data[0].Append(Value::UBIGINT(data.count));
	data.finished = true;
}

void DuckDBApproxDatabaseCountFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction(set.SystemObjectName("approx_database_count"), {}, DuckDBApproxDatabaseCountFunction,
	                              DuckDBApproxDatabaseCountBind, DuckDBApproxDatabaseCountInit));
}

} // namespace duckdb
