#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/session/client_context.hpp"
#include "server/catalog/secret/manager.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

struct DuckDBSecretsBindData : public TableFunctionData {
	SecretDisplayType display = SecretDisplayType::REDACTED;
};

std::unique_ptr<FunctionData> BindSecrets(ClientContext &context, TableFunctionBindInput &input) {
	auto result = std::make_unique<DuckDBSecretsBindData>();
	if (auto entry = input.named_parameters.find("redact"); entry != input.named_parameters.end()) {
		if (entry->second.IsNull()) {
			throw InvalidInputException("Cannot use NULL as argument for redact");
		}
		if (!BooleanValue::Get(entry->second)) {
			result->display = SecretDisplayType::UNREDACTED;
		}
	}
	if (result->display == SecretDisplayType::UNREDACTED && !Settings::Get<AllowUnredactedSecretsSetting>(context)) {
		throw InvalidInputException("Displaying unredacted secrets is disabled");
	}
	return result;
}

struct ListedSecret {
	SecretEntry entry;
	SecretDisplayType display;
};

constexpr std::tuple SECRET_COLUMNS {
    Col {"name", [](auto &row) -> auto & { return row.entry.secret->GetName(); }},
    Col {"type", [](auto &row) -> auto & { return row.entry.secret->GetType(); }},
    Col {"provider", [](auto &row) -> auto & { return row.entry.secret->GetProvider(); }},
    Col {"persistent", [](auto &row) { return row.entry.persist_type == SecretPersistType::PERSISTENT; }},
    Col {"storage", [](auto &row) -> auto & { return row.entry.storage_mode; }},
    Col {"scope", [](auto &row) -> auto & { return row.entry.secret->GetScope(); }},
    Col {"secret_string", [](auto &row) { return row.entry.secret->ToString(row.display); }},
};

ListedRows<ListedSecret> ListSecrets(ClientContext &context, TableFunctionInitInput &input) {
	const auto display = input.bind_data->Cast<DuckDBSecretsBindData>().display;
	std::vector<ListedSecret> rows;
	for (auto &secret :
	     SecretManager::Get(context).AllSecrets(CatalogTransaction::GetSystemCatalogTransaction(context))) {
		rows.emplace_back(std::move(secret), display);
	}
	return rows;
}

} // namespace

void DuckDBSecretsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<SECRET_COLUMNS, ListSecrets, BindSecrets>("sdb_secrets");
	function.GetSignature().WithTypedKwargs("options",
	                                        [](TypedKwargs &options) { options.Add("redact", LogicalType::BOOLEAN); });
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
