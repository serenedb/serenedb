#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/common/file_system.hpp"
#include <map>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

namespace duckdb {

struct DuckDBWhichSecretData : public GlobalTableFunctionState {
	DuckDBWhichSecretData() : finished(false) {
	}
	bool finished;
};

struct DuckDBWhichSecretBindData : public TableFunctionData {
	explicit DuckDBWhichSecretBindData(TableFunctionBindInput &tf_input) : inputs(tf_input.inputs) {};

	std::vector<duckdb::Value> inputs;
};

static std::unique_ptr<FunctionData> DuckDBWhichSecretBind(ClientContext &context, TableFunctionBindInput &input,
                                                      std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("persistent");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("storage");
	return_types.emplace_back(LogicalType::VARCHAR);

	return std::make_unique<DuckDBWhichSecretBindData>(input);
}

std::unique_ptr<GlobalTableFunctionState> DuckDBWhichSecretInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<DuckDBWhichSecretData>();
}

void DuckDBWhichSecretFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBWhichSecretData>();
	if (data.finished) {
		// finished returning values
		return;
	}
	auto &bind_data = data_p.bind_data->Cast<DuckDBWhichSecretBindData>();

	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);

	auto &inputs = bind_data.inputs;
	auto path = inputs[0].ToString();
	auto type = inputs[1].ToString();
	auto secret_match = secret_manager.LookupSecret(transaction, path, type);
	if (secret_match.HasMatch()) {
		auto &secret_entry = *secret_match.secret_entry;
		output.data[0].Append(Value(secret_entry.secret->GetName()));
		output.data[1].Append(Value(magic_enum::enum_name(secret_entry.persist_type)));
		output.data[2].Append(Value(secret_entry.storage_mode));
	}
	data.finished = true;
}

void DuckDBWhichSecretFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction which_secret("which_secret",
	                           FunctionSignature()
	                               .AddPositionalOnly("path", LogicalType::VARCHAR)
	                               .AddPositionalOnly("type", LogicalType::VARCHAR),
	                           DuckDBWhichSecretFunction, DuckDBWhichSecretBind, DuckDBWhichSecretInit);
	which_secret.required_capability = RoleCapability::Superuser;
	set.AddFunction(which_secret);
}

} // namespace duckdb
