#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

struct DuckDBWhichSecretBindData : public TableFunctionData {
	std::string path;
	std::string type;
};

std::unique_ptr<FunctionData> BindWhichSecret(ClientContext &, TableFunctionBindInput &input) {
	auto result = std::make_unique<DuckDBWhichSecretBindData>();
	result->path = input.inputs[0].ToString();
	result->type = input.inputs[1].ToString();
	return result;
}

constexpr std::tuple WHICH_SECRET_COLUMNS {
    Col {"name", [](auto &row) -> auto & { return row->secret->GetName(); }},
    Col {"persistent", [](auto &row) { return magic_enum::enum_name(row->persist_type); }},
    Col {"storage", [](auto &row) -> auto & { return row->storage_mode; }},
};

ListedRows<std::unique_ptr<SecretEntry>> ListWhichSecret(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<DuckDBWhichSecretBindData>();
	auto match = SecretManager::Get(context).LookupSecret(CatalogTransaction::GetSystemCatalogTransaction(context),
	                                                      bind_data.path, bind_data.type);
	std::vector<std::unique_ptr<SecretEntry>> rows;
	if (match.HasMatch()) {
		rows.push_back(std::move(match.secret_entry));
	}
	return rows;
}

} // namespace

void DuckDBWhichSecretFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<WHICH_SECRET_COLUMNS, ListWhichSecret, BindWhichSecret>(
	    "which_secret", FunctionSignature()
	                        .AddPositionalOnly("path", LogicalType::VARCHAR)
	                        .AddPositionalOnly("type", LogicalType::VARCHAR));
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
