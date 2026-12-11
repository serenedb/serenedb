#include "iresearch/clickhouse/clickhouse_secrets.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <string_view>
#include <vector>

namespace duckdb {

namespace {

struct ConnectionOptionAlias {
	std::string_view alias;
	std::string_view name;
};

} // namespace

// clang-format off
static const vector<string> connection_option_names = {
  "host",
  "port",
  "user",
  "password",
  "database",
  "secure",
  "compression"
};

static constexpr ConnectionOptionAlias connection_option_aliases[] = {
  {"username", "user"},
  {"dbname", "database"},
  {"db", "database"},
  {"hostname", "host"}
};

static const vector<string> other_option_names = {
  "uri"
};
// clang-format on

static std::string_view ResolveAlias(std::string_view input_name) {
	const auto *it = absl::c_find_if(connection_option_aliases,
	                                 [&](const ConnectionOptionAlias &entry) { return entry.alias == input_name; });
	return it == std::end(connection_option_aliases) ? input_name : it->name;
}

SecretType ClickHouseSecrets::CreateType() {
	SecretType secret_type;
	secret_type.name = "clickhouse";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

unique_ptr<BaseSecret> ClickHouseSecrets::CreateFunction(ClientContext &context, CreateSecretInput &input) {
	vector<string> prefix_paths;
	auto result = make_uniq<KeyValueSecret>(prefix_paths, "clickhouse", "config", input.name);
	for (const auto &named_param : input.options) {
		auto input_name = StringUtil::Lower(named_param.first);
		const auto name = ResolveAlias(input_name);
		if (!absl::c_linear_search(connection_option_names, name) && !absl::c_linear_search(other_option_names, name)) {
			throw InternalException(
			    absl::StrCat("Unknown named parameter for a ClickHouse secret: '", named_param.first, "'"));
		}
		result->secret_map[Identifier(name)] = named_param.second.ToString();
	}
	result->redact_keys = {"password", "uri"};
	return std::move(result);
}

void ClickHouseSecrets::SetSecretParameters(CreateSecretFunction &function) {
	for (const string &name : connection_option_names) {
		function.named_parameters[Identifier(name)] = LogicalType::VARCHAR;
	}
	for (const auto &entry : connection_option_aliases) {
		function.named_parameters[Identifier(entry.alias)] = LogicalType::VARCHAR;
	}
	// other options
	function.named_parameters[Identifier("uri")] = LogicalType::VARCHAR;
}

} // namespace duckdb
