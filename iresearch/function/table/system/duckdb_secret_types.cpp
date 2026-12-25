#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

namespace duckdb {
namespace {

constexpr std::tuple SECRET_TYPE_COLUMNS {
    Col {"type", &SecretType::name},
    Col {"default_provider", &SecretType::default_provider},
    Col {"extension", &SecretType::extension},
};

ListedRows<SecretType> ListSecretTypes(ClientContext &context, TableFunctionInitInput &) {
	return SecretManager::Get(context).AllSecretTypes();
}

} // namespace

void DuckDBSecretTypesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<SECRET_TYPE_COLUMNS, ListSecretTypes>("sdb_secret_types"));
}

} // namespace duckdb
