#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/connection_manager.hpp"

namespace duckdb {

struct DuckDBConnectionCountData : public GlobalTableFunctionState {
	DuckDBConnectionCountData() : count(0), finished(false) {
	}
	idx_t count;
	bool finished;
};

static std::unique_ptr<FunctionData> DuckDBConnectionCountBind(ClientContext &context, TableFunctionBindInput &input,
                                                          std::vector<LogicalType> &return_types,
                                                          std::vector<Identifier> &names) {
	names.emplace_back("count");
	return_types.emplace_back(LogicalType::UBIGINT);
	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBConnectionCountInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBConnectionCountData>();
	auto &conn_manager = context.db->GetConnectionManager();
	result->count = conn_manager.GetConnectionCount();
	return std::move(result);
}

void DuckDBConnectionCountFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBConnectionCountData>();
	if (data.finished) {
		return;
	}
	output.data[0].Append(Value::UBIGINT(data.count));
	data.finished = true;
}

void DuckDBConnectionCountFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction(set.SystemObjectName("connection_count"), {}, DuckDBConnectionCountFunction,
	                              DuckDBConnectionCountBind, DuckDBConnectionCountInit));
}

} // namespace duckdb
