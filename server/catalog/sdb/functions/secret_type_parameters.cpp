#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

namespace duckdb {
namespace {

struct ListedSecretTypeParameter {
	std::string secret_type;
	Identifier provider;
	Identifier name;
	LogicalType type;
};

constexpr std::tuple SECRET_TYPE_PARAMETER_COLUMNS {
    Col {"type", &ListedSecretTypeParameter::secret_type},
    Col {"provider", &ListedSecretTypeParameter::provider},
    Col {"name", &ListedSecretTypeParameter::name},
    Col {"parameter_type", [](auto &row) { return row.type.ToString(); }},
    Col {"description", [](auto &) { return std::optional<std::string_view> {}; }},
};

ListedRows<ListedSecretTypeParameter> ListSecretTypeParameters(ClientContext &context, TableFunctionInitInput &) {
	std::vector<ListedSecretTypeParameter> rows;
	for (const auto &function : SecretManager::Get(context).AllSecretFunctions()) {
		for (const auto &[name, type] : function.named_parameters) {
			rows.emplace_back(function.secret_type, function.provider, name, type);
		}
	}
	return rows;
}

} // namespace

void DuckDBSecretTypeParametersFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(
	    ListingFunction<SECRET_TYPE_PARAMETER_COLUMNS, ListSecretTypeParameters>("sdb_secret_type_parameters"));
}

} // namespace duckdb
