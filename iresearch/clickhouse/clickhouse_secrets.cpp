#include "iresearch/clickhouse/clickhouse_secrets.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <vector>
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

// clang-format off
static const std::vector<std::string> connection_option_names = {
  "host",
  "port",
  "user",
  "password",
  "database",
  "secure",
  "compression"
};

static const irs::containers::NodeHashMap<std::string, std::string> connection_option_aliases = {
  {"username", "user"},
  {"dbname", "database"},
  {"db", "database"},
  {"hostname", "host"}
};

static const std::vector<std::string> other_option_names = {
  "uri"
};
// clang-format on

static std::string_view ResolveAlias(std::string_view input_name ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	auto it = connection_option_aliases.find(input_name);
	if (it == connection_option_aliases.end()) {
		return input_name;
	}
	return it->second;
}

SecretType ClickHouseSecrets::CreateType() {
	SecretType secret_type;
	secret_type.name = "clickhouse";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

std::unique_ptr<BaseSecret> ClickHouseSecrets::CreateFunction(ClientContext &context, CreateSecretInput &input) {
	std::vector<std::string> prefix_paths;
	auto result = std::make_unique<KeyValueSecret>(prefix_paths, "clickhouse", "config", input.name);
	for (const auto &named_param : input.options) {
		auto input_name = absl::AsciiStrToLower(named_param.first);
		const auto name = ResolveAlias(input_name);
		if (!absl::c_linear_search(connection_option_names, name) && !absl::c_linear_search(other_option_names, name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Unknown named parameter for a ClickHouse secret: '", named_param.first, "'"));
		}
		result->secret_map[Identifier(name)] = named_param.second.ToString();
	}
	result->redact_keys = {"password", "uri"};
	return std::move(result);
}

void ClickHouseSecrets::SetSecretParameters(CreateSecretFunction &function) {
	for (const std::string &name : connection_option_names) {
		function.named_parameters[Identifier(name)] = LogicalType::VARCHAR;
	}
	for (auto &en : connection_option_aliases) {
		function.named_parameters[Identifier(en.first)] = LogicalType::VARCHAR;
	}
	// other options
	function.named_parameters[Identifier("uri")] = LogicalType::VARCHAR;
}

} // namespace duckdb
