#include "iresearch/postgres/postgres_secrets.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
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
static const std::vector<std::string> connection_option_names = {
  "host",
  "hostaddr",
  "port",
  "dbname",
  "user",
  "password",
  "passfile",
  "require_auth",
  "channel_binding",
  "connect_timeout",
  "client_encoding",
  "options",
  "application_name",
  "fallback_application_name",
  "keepalives",
  "keepalives_idle",
  "keepalives_interval",
  "keepalives_count",
  "tcp_user_timeout",
  "replication",
  "gssencmode",
  "sslmode",
  "requiressl",
  "sslnegotiation",
  "sslcompression",
  "sslcert",
  "sslkey",
  "sslkeylogfile",
  "sslpassword",
  "sslcertmode",
  "sslrootcert",
  "sslcrl",
  "sslcrldir",
  "sslsni",
  "requirepeer",
  "ssl_min_protocol_version",
  "ssl_max_protocol_version",
  "min_protocol_version",
  "max_protocol_version",
  "krbsrvname",
  "gsslib",
  "gssdelegation",
  "scram_client_key",
  "scram_server_key",
  "service",
  "target_session_attrs",
  "load_balance_hosts",
  "oauth_issuer",
  "oauth_client_id",
  "oauth_client_secret",
  "oauth_scope"
};

static constexpr ConnectionOptionAlias connection_option_aliases[] = {
  {"database", "dbname"},
  {"hostname", "host"},
  {"username", "user"}
};

static const std::vector<std::string> other_option_names = {
  "uri",
  "aws_rds_secret"
};
// clang-format on

std::string_view PostgresSecrets::ResolveAlias(std::string_view input_name) {
	const auto *it = absl::c_find_if(connection_option_aliases,
	                                 [&](const ConnectionOptionAlias &entry) { return entry.alias == input_name; });
	return it == std::end(connection_option_aliases) ? input_name : it->name;
}

const std::vector<std::string> &PostgresSecrets::ConnectionOptionNames() {
	return connection_option_names;
}

SecretType PostgresSecrets::CreateType() {
	SecretType secret_type;
	secret_type.name = "postgres";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

SecretType PostgresSecrets::CreateRdsType() {
	SecretType secret_type;
	secret_type.name = "rds";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "credential_chain";
	return secret_type;
}

std::unique_ptr<BaseSecret> PostgresSecrets::CreateFunction(ClientContext &context, CreateSecretInput &input) {
	std::vector<std::string> prefix_paths;
	auto result = std::make_unique<KeyValueSecret>(prefix_paths, "postgres", "config", input.name);
	for (const auto &named_param : input.options) {
		auto input_name = absl::AsciiStrToLower(named_param.first);
		const auto name = ResolveAlias(input_name);
		if (!absl::c_linear_search(connection_option_names, name) && !absl::c_linear_search(other_option_names, name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Unknown named parameter for a Postgres secret: '", named_param.first, "'"));
		}
		result->secret_map[Identifier(name)] = named_param.second.ToString();
	}
	result->redact_keys = RedactedOptionNames();
	return std::move(result);
}

const identifier_set_t &PostgresSecrets::RedactedOptionNames() {
	static const identifier_set_t names {"password", "sslpassword", "oauth_client_secret", "uri"};
	return names;
}

void PostgresSecrets::SetSecretParameters(CreateSecretFunction &function) {
	for (const std::string &name : connection_option_names) {
		function.named_parameters[Identifier(name)] = LogicalType::VARCHAR;
	}
	for (const auto &entry : connection_option_aliases) {
		function.named_parameters[Identifier(entry.alias)] = LogicalType::VARCHAR;
	}
	// other options
	function.named_parameters["uri"] = LogicalType::VARCHAR;
	function.named_parameters["aws_rds_secret"] = LogicalType::VARCHAR;
}

} // namespace duckdb
