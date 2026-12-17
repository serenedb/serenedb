#include "iresearch/postgres/postgres_aws.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <stdexcept>

#include "iresearch/parser/keyword_helper.hpp"

#include "iresearch/postgres/postgres_secrets.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

bool PostgresAwsRdsTokenConfig::Enabled() {
	return !rds_secret_name.empty();
}

int64_t PostgresAwsRdsTokenConfig::MaxAgeSeconds() {
	return expiration_seconds - 60;
}

static std::string MakeCreateSecretQuery(const std::string &template_secret_name, const std::string &secret_name,
                                         const KeyValueSecret &kv_secret) {
	const auto options = absl::StrJoin(kv_secret.secret_map, "", [](std::string *out, const auto &en) {
		absl::StrAppend(out, "  ", en.first.GetIdentifierName(), " ", en.second.ToSQLString(), ",\n");
	});
	return absl::StrCat("CREATE OR REPLACE TEMPORARY SECRET \"", secret_name,
	                    "\" (\n  TYPE rds,\n  PROVIDER credential_chain,\n", options, "  RDS_TEMPLATE_SECRET_NAME ",
	                    PostgresUtils::WriteLiteral(template_secret_name), "\n)");
}

static void RunQuery(Connection &conn, const std::string &query, std::string_view err_msg = {}) {
	auto res = conn.Query(query);
	if (res->HasError()) {
		if (err_msg.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
			                ERR_MSG("Error generating RDS IAM token: ", res->GetError()));
		} else {
			const auto error_type = magic_enum::enum_name(res->GetErrorType());
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
			                ERR_MSG("Error generating RDS IAM token, type: ", error_type, ", ", err_msg));
		}
	}
}

static std::unique_ptr<SecretEntry> GetRdsSecret(SecretManager &secret_manager, Connection &conn, const std::string &name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(*conn.context);
	auto secret_entry = secret_manager.GetSecretByName(transaction, name);
	if (!secret_entry) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("Specified RDS secret with name: \"", name, "\" not found"));
	}
	return secret_entry;
}

std::string PostgresAws::GenerateRdsAuthToken(AttachedDatabase &attached_db,
                                              const PostgresAwsRdsTokenConfig &token_config) {
	DatabaseInstance &db = attached_db.GetDatabase();
	Connection conn(db);
	RunQuery(conn, "LOAD aws");
	RunQuery(conn, "BEGIN TRANSACTION");
	absl::Cleanup rollback = [&conn] {
		conn.Query("ROLLBACK");
	};

	SecretManager &secret_manager = SecretManager::Get(db);
	auto template_secret = GetRdsSecret(secret_manager, conn, token_config.rds_secret_name);
	const auto &kv_template_secret = dynamic_cast<const KeyValueSecret &>(*template_secret->secret);

	std::string secret_name =
	    absl::StrCat(token_config.rds_secret_name, "_", attached_db.GetName().GetIdentifierName(), "_postgres_temp");
	std::string create_secret_query =
	    MakeCreateSecretQuery(token_config.rds_secret_name, secret_name, kv_template_secret);

	std::string drop_secret_query = absl::StrCat("DROP SECRET ", PostgresUtils::WriteIdentifier(secret_name));
	RunQuery(conn, create_secret_query,
	         absl::StrCat("error creating RDS secret from template: ", token_config.rds_secret_name));
	absl::Cleanup drop_secret = [&conn, &drop_secret_query] {
		conn.Query(drop_secret_query);
	};

	auto secret = GetRdsSecret(secret_manager, conn, secret_name);
	const auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret->secret);
	std::string token = kv_secret.TryGetValue("session_token").ToString();

	if (token.find("X-Amz-Algorithm") == std::string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
		                ERR_MSG("Unable to generate RDS IAM token for secret with name: \"",
		                        token_config.rds_secret_name, "\""));
	}

	return token;
}

static std::string ExtractString(const KeyValueSecret &kv, std::string_view name) {
	Value val = kv.TryGetValue(Identifier(name));
	if (val.IsNull()) {
		return {};
	}
	std::string str = StringValue::Get(val);
	absl::StripAsciiWhitespace(&str);
	return str;
}

PostgresAwsRdsTokenConfig PostgresAws::ExtractTokenConfigFromSecret(optional_ptr<SecretEntry> secret_entry) {
	PostgresAwsRdsTokenConfig config;
	if (!secret_entry) {
		return config;
	}
	const auto &kv = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

	config.rds_secret_name = ExtractString(kv, "aws_rds_secret");
	if (config.rds_secret_name.empty()) {
		return config;
	}

	std::string password = ExtractString(kv, "password");
	if (!password.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Invalid AWS RDS IAM auth secret configuration: 'PASSWORD' parameters must not be "
		                        "specified - generated IAM token will be used instead of the password"));
	}

	// Build the base connection string (without password)
	for (const std::string &opt_name : PostgresSecrets::ConnectionOptionNames()) {
		if (opt_name == "password" || opt_name == "passfile") {
			continue;
		}
		config.base_connection_string += PostgresUtils::ExtractConnectionOption(kv, opt_name);
	}

	return config;
}

} // namespace duckdb
