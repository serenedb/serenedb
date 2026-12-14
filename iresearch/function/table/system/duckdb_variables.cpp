#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

struct VariableData {
	std::string name;
	Value value;
};

struct DuckDBVariablesData : public GlobalTableFunctionState {
	DuckDBVariablesData() : offset(0) {
	}

	std::vector<VariableData> variables;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBVariablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                    std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("value");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("type");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBVariablesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBVariablesData>();
	auto &config = ClientConfig::GetConfig(context);

	for (auto &entry : config.user_variables) {
		VariableData data;
		data.name = entry.first.GetIdentifierName();
		data.value = entry.second;
		result->variables.push_back(std::move(data));
	}
	return std::move(result);
}

void DuckDBVariablesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBVariablesData>();
	if (data.offset >= data.variables.size()) {
		// finished returning values
		return;
	}
	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;

	// name, VARCHAR
	auto &name = output.data[0];
	// value, VARCHAR
	auto &value = output.data[1];
	// type, VARCHAR
	auto &type = output.data[2];

	while (data.offset < data.variables.size() && count < STANDARD_VECTOR_SIZE) {
		auto &variable_entry = data.variables[data.offset++];

		name.Append(Value(variable_entry.name));
		value.Append(Value(variable_entry.value.ToString()));
		type.Append(Value(variable_entry.value.type().ToString()));
		count++;
	}
}

void DuckDBVariablesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction(set.SystemObjectName("variables"), {}, DuckDBVariablesFunction, DuckDBVariablesBind,
	                              DuckDBVariablesInit));
}

} // namespace duckdb
