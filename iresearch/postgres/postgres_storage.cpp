#include "iresearch/duckdb.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/main/settings.hpp"
#include "iresearch/postgres/postgres_secrets.hpp"
#include "iresearch/postgres/postgres_storage.hpp"
#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/postgres/storage/postgres_transaction_manager.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

static std::vector<std::string> ExtractSchemas(Value &value) {
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Value for \"SCHEMA\" option must not be null"));
	}
	switch (value.type().id()) {
	case LogicalTypeId::VARCHAR: {
		std::vector<std::string> res;
		const std::string &name = StringValue::Get(value);
		if (name.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Value \"SCHEMA\" option must be not empty"));
		}
		res.push_back(name);
		return res;
	}
	case LogicalTypeId::LIST: {
		if (ListType::GetChildType(value.type()).id() != LogicalTypeId::VARCHAR) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Value for \"SCHEMA\" option must be either \"VARCHAR\" or \"VARCHAR[]\", was: \"",
			                        value.type().ToString(), "\""));
		}
		std::vector<std::string> res;
		for (const Value &en : ListValue::GetChildren(value)) {
			if (en.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				                ERR_MSG("Values for \"SCHEMA\" option must not be null"));
			}
			const std::string &name = StringValue::Get(en);
			if (name.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Values \"SCHEMA\" option must be not empty"));
			}
			res.push_back(name);
		}
		return res;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Value for `SCHEMA` option must be either \"VARCHAR\" or \"VARCHAR[]\", was: \"",
		                        value.type().ToString(), "\""));
	}
}

//! The connect display is rendered verbatim into the shell prompt, so reject anything that could take over the
//! terminal or trip up the code that renders it
static std::string ExtractConnectDisplay(Value &value) {
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("Value for \"CONNECT_DISPLAY\" option must not be null"));
	}
	// generous upper bound - this is only here to keep pathological input from making the prompt unusable,
	// every realistic endpoint is far below it
	const idx_t max_width = 1024;
	auto display = value.ToString();
	// this has to happen before anything below inspects the string - RenderWidth walks UTF-8 sequences and
	// relies on them being well formed
	if (!Utf8Proc::IsValid(display.c_str(), display.size())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
		                ERR_MSG("Value for \"CONNECT_DISPLAY\" option must be valid UTF-8"));
	}
	for (idx_t i = 0; i < display.size(); i++) {
		auto c = static_cast<unsigned char>(display[i]);
		// C0 control characters and DEL
		bool is_control = c < 0x20 || c == 0x7f;
		// C1 control characters - these are encoded as 0xC2 0x80 through 0xC2 0x9F in UTF-8
		if (c == 0xc2 && i + 1 < display.size()) {
			auto next = static_cast<unsigned char>(display[i + 1]);
			is_control = is_control || (next >= 0x80 && next <= 0x9f);
		}
		if (is_control) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Value for \"CONNECT_DISPLAY\" option must not contain control characters - the "
			                        "value is rendered directly into the shell prompt"));
		}
	}
	auto width = Utf8Proc::RenderWidth(display);
	if (width > max_width) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Value for \"CONNECT_DISPLAY\" option must be at most ", max_width, " columns wide, was ",
		                        idx_t(width)));
	}
	return display;
}

static PostgresTextProtocolMode ExtractTextProtocolMode(Value &value) {
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("Value for \"USE_TEXT_PROTOCOL\" option must not be null"));
	}
	if (value.type().id() == LogicalTypeId::BOOLEAN) {
		return BooleanValue::Get(value) ? PostgresTextProtocolMode::TEXT : PostgresTextProtocolMode::BINARY;
	}
	auto param = value.ToString();
	auto lparam = absl::AsciiStrToLower(param);
	if (lparam == "auto") {
		return PostgresTextProtocolMode::AUTO;
	}
	if (lparam == "true") {
		return PostgresTextProtocolMode::TEXT;
	}
	if (lparam == "false") {
		return PostgresTextProtocolMode::BINARY;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Invalid value \"", param, "\" for use_text_protocol, expected TRUE, FALSE or AUTO"));
}

static std::unique_ptr<Catalog> PostgresAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const std::string &name, AttachInfo &info,
                                          AttachOptions &attach_options) {
	auto &config = DBConfig::GetConfig(context);
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
		                ERR_MSG("Attaching Postgres databases is disabled through configuration"));
	}
	std::string attach_path = info.path;

	std::string secret_name;
	std::vector<std::string> schemas_to_load;
	PostgresIsolationLevel isolation_level = PostgresIsolationLevel::REPEATABLE_READ;
	PostgresTextProtocolMode text_protocol_mode = PostgresTextProtocolMode::AUTO;
	PostgresRemoteMode remote_mode = PostgresRemoteMode::AUTO;
	std::string secret_storage_table_name;
	bool secret_storage_table_specified_explicitly = false;
	std::string connect_display;
	std::string connection_options;
	std::string credentials;
	for (auto &entry : attach_options.options) {
		auto lower_name = absl::AsciiStrToLower(entry.first);
		if (lower_name == "secret") {
			secret_name = entry.second.ToString();
		} else if (lower_name == "schema") {
			schemas_to_load = ExtractSchemas(entry.second);
		} else if (lower_name == "isolation_level") {
			auto param = entry.second.ToString();
			auto lparam = absl::AsciiStrToLower(param);
			if (lparam == "read committed") {
				isolation_level = PostgresIsolationLevel::READ_COMMITTED;
			} else if (lparam == "repeatable read") {
				isolation_level = PostgresIsolationLevel::REPEATABLE_READ;
			} else if (lparam == "serializable") {
				isolation_level = PostgresIsolationLevel::SERIALIZABLE;
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Invalid value \"", param,
				                        "\" for isolation_level, expected READ COMMITTED, REPEATABLE READ or SERIALIZABLE"));
			}
		} else if (lower_name == "use_text_protocol") {
			text_protocol_mode = ExtractTextProtocolMode(entry.second);
		} else if (lower_name == "remote") {
			if (entry.second.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				                ERR_MSG("Value for \"REMOTE\" option must not be null"));
			}
			remote_mode = BooleanValue::Get(entry.second.DefaultCastAs(LogicalType::BOOLEAN))
			                  ? PostgresRemoteMode::REMOTE
			                  : PostgresRemoteMode::LOCAL;
		} else if (lower_name == "secret_storage_table") {
			secret_storage_table_name = entry.second.ToString();
			secret_storage_table_specified_explicitly = true;
		} else if (lower_name == "connect_display") {
			connect_display = ExtractConnectDisplay(entry.second);
		} else {
			const auto name = PostgresSecrets::ResolveAlias(lower_name);
			auto &names = PostgresSecrets::ConnectionOptionNames();
			if (!absl::c_linear_search(names, name)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
				                ERR_MSG("Unrecognized option for Postgres attach: ", entry.first));
			}
			auto &options = PostgresSecrets::RedactedOptionNames().contains(name) ? credentials : connection_options;
			absl::StrAppend(&options, name, "=", PostgresUtils::EscapeConnectionString(entry.second.ToString()), " ");
		}
	}
	attach_path.insert(0, connection_options);
	SecretStorageTable secret_storage_table(std::move(secret_storage_table_name),
	                                        secret_storage_table_specified_explicitly);
	return std::make_unique<PostgresCatalog>(context, db, std::move(attach_path), std::move(credentials),
	                                  attach_options.access_mode, std::move(schemas_to_load), isolation_level,
	                                  secret_name, std::move(secret_storage_table), text_protocol_mode, remote_mode,
	                                  std::move(connect_display));
}

static std::unique_ptr<TransactionManager> PostgresCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                                       AttachedDatabase &db, Catalog &catalog) {
	auto &postgres_catalog = catalog.Cast<PostgresCatalog>();
	return std::make_unique<PostgresTransactionManager>(db, postgres_catalog);
}

PostgresStorageExtension::PostgresStorageExtension() {
	attach = PostgresAttach;
	create_transaction_manager = PostgresCreateTransactionManager;
	user_options = {"host",
	                "hostname",
	                "hostaddr",
	                "port",
	                "dbname",
	                "database",
	                "user",
	                "username",
	                "password",
	                "connect_timeout",
	                "client_encoding",
	                "options",
	                "application_name",
	                "keepalives",
	                "keepalives_idle",
	                "keepalives_interval",
	                "keepalives_count",
	                "tcp_user_timeout",
	                "sslmode",
	                "sslnegotiation",
	                "sslcompression",
	                "sslsni",
	                "ssl_min_protocol_version",
	                "ssl_max_protocol_version",
	                "min_protocol_version",
	                "max_protocol_version",
	                "target_session_attrs",
	                "load_balance_hosts",
	                "channel_binding",
	                "schema",
	                "isolation_level",
	                "use_text_protocol"};
	password_options = {"password"};
	user_forced_options = {{"require_auth", Value("password,md5,scram-sha-256")}};
}

} // namespace duckdb
