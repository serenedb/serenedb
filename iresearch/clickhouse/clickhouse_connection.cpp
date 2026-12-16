#include "iresearch/duckdb.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

#include <clickhouse/client.h>
#include <clickhouse/exceptions.h>

#include <atomic>
#include <cctype>
#include <chrono>

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_logging.hpp"

namespace duckdb {

uint16_t ParseClickHousePort(std::string_view value) {
	uint32_t port;
	if (!absl::SimpleAtoi(value, &port)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid ClickHouse port: '", value, "'"));
	}
	return NumericCast<uint16_t>(port);
}

static void ApplyParam(ClickHouseConnectionParams &result, std::string_view key, std::string_view value) {
	auto lkey = absl::AsciiStrToLower(key);
	if (lkey == "host" || lkey == "hostname") {
		result.host = value;
	} else if (lkey == "port") {
		result.port = ParseClickHousePort(value);
	} else if (lkey == "user" || lkey == "username") {
		result.user = value;
	} else if (lkey == "password" || lkey == "passwd") {
		result.password = value;
	} else if (lkey == "database" || lkey == "dbname" || lkey == "db") {
		result.database = value;
	} else if (lkey == "secure" || lkey == "ssl") {
		auto lvalue = absl::AsciiStrToLower(value);
		result.secure = lvalue == "true" || lvalue == "1" || lvalue == "yes" || lvalue == "on";
	} else if (lkey == "compression") {
		auto lvalue = absl::AsciiStrToLower(value);
		if (lvalue == "none") {
			result.compression = clickhouse::CompressionMethod::None;
		} else if (lvalue == "zstd") {
			result.compression = clickhouse::CompressionMethod::ZSTD;
		} else if (lvalue == "lz4") {
			result.compression = clickhouse::CompressionMethod::LZ4;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Unknown ClickHouse compression method \"", value, "\""));
		}
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
		                ERR_MSG("Unrecognized ClickHouse connection option \"", key, "\""));
	}
}

static ClickHouseConnectionParams ParseURI(std::string_view connection_string) {
	ClickHouseConnectionParams result;

	auto rest = connection_string;
	auto scheme_end = rest.find("://");
	auto scheme = absl::AsciiStrToLower(rest.substr(0, scheme_end));
	if (scheme == "clickhouses" || scheme == "https") {
		result.secure = true;
	}
	rest = rest.substr(scheme_end + 3);

	// Split the authority (userinfo@host:port) from the trailing path/query: the
	// authority ends at the first '/' or '?'. Isolating it BEFORE removing
	// userinfo means a '/' or '?' inside a user/password is never mistaken for
	// the path separator.
	std::string_view tail;
	auto authority_end = rest.find_first_of("/?");
	if (authority_end != std::string::npos) {
		tail = rest.substr(authority_end);
		rest = rest.substr(0, authority_end);
	}

	// optional userinfo: split from host on the LAST '@' (a password may itself
	// contain '@'); within the userinfo the FIRST ':' splits user from password.
	auto at_pos = rest.rfind('@');
	if (at_pos != std::string::npos) {
		auto userinfo = rest.substr(0, at_pos);
		rest = rest.substr(at_pos + 1);
		auto colon_pos = userinfo.find(':');
		if (colon_pos != std::string::npos) {
			result.user = userinfo.substr(0, colon_pos);
			result.password = userinfo.substr(colon_pos + 1);
		} else {
			result.user = userinfo;
		}
	}

	// host[:port], IPv6-aware. Forms: "host", "host:port", "[ipv6]", "[ipv6]:port",
	// and a bare "ipv6" literal (e.g. ::1) which contains multiple colons and has
	// no port. A naive rfind(':') would split "::1" into host "::" + port "1".
	bool explicit_port = false;
	if (!rest.empty() && rest.front() == '[') {
		auto close = rest.find(']');
		if (close == std::string::npos) {
			result.host = rest;
		} else {
			result.host = rest.substr(1, close - 1);
			auto after = rest.substr(close + 1);
			if (!after.empty() && after.front() == ':') {
				result.port = ParseClickHousePort(after.substr(1));
				explicit_port = true;
			}
		}
	} else {
		const auto ncolon = absl::c_count(rest, ':');
		if (ncolon > 1) {
			// bare IPv6 literal without brackets or port (e.g. ::1)
			result.host = rest;
		} else if (ncolon == 1) {
			auto colon_pos = rest.rfind(':');
			result.host = rest.substr(0, colon_pos);
			result.port = ParseClickHousePort(rest.substr(colon_pos + 1));
			explicit_port = true;
		} else {
			result.host = rest;
		}
	}

	// path (database) and query (?key=value&...) options, parsed from the tail
	// split off the authority above.
	if (!tail.empty()) {
		std::string_view path = tail, query;
		auto qpos = tail.find('?');
		if (qpos != std::string::npos) {
			path = tail.substr(0, qpos);
			query = tail.substr(qpos + 1);
		}
		if (path.size() > 1 && path.front() == '/') {
			result.database = path.substr(1);
		}
		while (!query.empty()) {
			auto amp = query.find('&');
			auto kv = query.substr(0, amp);
			auto eq = kv.find('=');
			if (eq != std::string::npos) {
				auto qkey = kv.substr(0, eq);
				ApplyParam(result, qkey, kv.substr(eq + 1));
				if (absl::EqualsIgnoreCase(qkey, "port")) {
					explicit_port = true;
				}
			}
			if (amp == std::string::npos) {
				break;
			}
			query = query.substr(amp + 1);
		}
	}

	if (result.secure && !explicit_port) {
		result.port = 9440;
	}
	return result;
}

ClickHouseConnectionParams ClickHouseConnectionParams::FromConnectionString(std::string_view connection_string) {
	// Treat the input as a URI only when "://" is a real scheme separator at the
	// start -- before the first '=' and the first whitespace. A key=value DSN
	// whose VALUE legitimately contains "://" (e.g. password='http://tok@x') must
	// not be misrouted to the URI parser.
	{
		auto scheme_sep = connection_string.find("://");
		auto eq = connection_string.find('=');
		auto ws = connection_string.find_first_of(" \t");
		bool is_uri = scheme_sep != std::string::npos && (eq == std::string::npos || scheme_sep < eq) &&
		              (ws == std::string::npos || scheme_sep < ws);
		if (is_uri) {
			return ParseURI(connection_string);
		}
	}

	ClickHouseConnectionParams result;
	bool explicit_port = false;

	// Parse a space-delimited "key=value" connection string. A value may be
	// single-quoted to contain spaces (e.g. password='p w'); inside the quotes
	// a literal quote/backslash is backslash-escaped (libpq DSN rules). Bare
	// (unquoted) values parse exactly as before.
	const auto s = connection_string;
	size_t i = 0;
	while (i < s.size()) {
		while (i < s.size() && std::isspace(static_cast<unsigned char>(s[i]))) {
			i++;
		}
		if (i >= s.size()) {
			break;
		}
		size_t key_start = i;
		while (i < s.size() && s[i] != '=' && !std::isspace(static_cast<unsigned char>(s[i]))) {
			i++;
		}
		if (i >= s.size() || s[i] != '=') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Invalid ClickHouse connection option \"", s.substr(key_start, i - key_start),
			                        "\": expected key=value"));
		}
		const auto key = s.substr(key_start, i - key_start);
		i++; // skip '='
		std::string value;
		if (i < s.size() && s[i] == '\'') {
			i++; // opening quote
			while (i < s.size() && s[i] != '\'') {
				if (s[i] == '\\' && i + 1 < s.size()) {
					i++;
				}
				value += s[i++];
			}
			if (i >= s.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Invalid ClickHouse connection string: unterminated quoted value for \"", key,
				                        "\""));
			}
			i++; // closing quote
		} else {
			while (i < s.size() && !std::isspace(static_cast<unsigned char>(s[i]))) {
				value += s[i++];
			}
		}
		if (absl::EqualsIgnoreCase(key, "port")) {
			explicit_port = true;
		}
		ApplyParam(result, key, value);
	}

	if (result.secure && !explicit_port) {
		result.port = 9440;
	}
	return result;
}

clickhouse::ClientOptions ClickHouseConnectionParams::ToClientOptions() const {
	clickhouse::ClientOptions options;
	options.SetHost(host)
	    .SetPort(port)
	    .SetUser(user)
	    .SetPassword(password)
	    .SetDefaultDatabase(database)
	    .SetCompressionMethod(compression);
	if (secure) {
		options.SetSSLOptions(clickhouse::ClientOptions::SSLOptions {});
	}
	return options;
}

ClickHouseConnection::ClickHouseConnection(std::unique_ptr<clickhouse::Client> client_p) : client(std::move(client_p)) {
}

ClickHouseConnection ClickHouseConnection::Open(const ClickHouseConnectionParams &params) {
	TaskScheduler::BlockingScope blocking;
	try {
		return ClickHouseConnection(std::make_unique<clickhouse::Client>(params.ToClientOptions()));
	} catch (const std::exception &e) {
		throw IOException("Failed to connect to ClickHouse server at %s:%d: %s", params.host, (int)params.port,
		                  e.what());
	}
}

clickhouse::Client &ClickHouseConnection::GetClient() {
	if (!client) {
		throw IOException("ClickHouse connection is not open");
	}
	return *client;
}

clickhouse::Query ClickHouseConnection::MakeQuery(duckdb::ClientContext &context, const std::string &sql) {
	clickhouse::Query query(sql);
	Value timeout_val;
	if (context.TryGetCurrentSetting("ch_statement_timeout_millis", timeout_val) && !timeout_val.IsNull()) {
		auto ms = timeout_val.GetValue<uint64_t>();
		if (ms > 0) {
			// ClickHouse's max_execution_time is in (fractional) seconds; a per-query
			// SETTINGS keeps it off the pooled connection (no sticky session GUC).
			double seconds = static_cast<double>(ms) / 1000.0;
			query.SetSetting("max_execution_time", clickhouse::QuerySettingsField {absl::StrCat(seconds), 0});
		}
	}
	return query;
}

static void LogQuery(optional_ptr<ClientContext> context, const std::string &sql,
                     std::chrono::steady_clock::time_point start) {
	if (!context) {
		return;
	}
	auto duration =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
	DUCKDB_LOG(*context, ClickHouseQueryLogType, sql, duration);
}

template <class CALL>
static void LoggedCall(optional_ptr<ClientContext> context, const std::string &sql, CALL &&call) {
	TaskScheduler::BlockingScope blocking;
	auto start = std::chrono::steady_clock::now();
	try {
		call();
	} catch (...) {
		LogQuery(context, sql, start);
		throw;
	}
	LogQuery(context, sql, start);
}

static void SetOutputSettings(clickhouse::Query &query) {
	query.SetSetting("output_format_native_write_json_as_string", clickhouse::QuerySettingsField {"1", 0});
}

void ClickHouseConnection::Execute(optional_ptr<ClientContext> context, clickhouse::Query query) {
	SetOutputSettings(query);
	LoggedCall(context, query.GetText(), [&] { GetClient().Execute(query); });
}

void ClickHouseConnection::Select(optional_ptr<ClientContext> context, const std::string &sql,
                                  clickhouse::SelectCallback callback) {
	clickhouse::Query query(sql);
	query.OnData(std::move(callback));
	SetOutputSettings(query);
	LoggedCall(context, sql, [&] { GetClient().Select(query); });
}

void ClickHouseConnection::BeginSelect(optional_ptr<ClientContext> context, clickhouse::Query query) {
	SetOutputSettings(query);
	LoggedCall(context, query.GetText(), [&] { GetClient().BeginSelect(query); });
}

void ClickHouseConnection::BeginSelectWithExternalData(optional_ptr<ClientContext> context, clickhouse::Query query,
                                                       const clickhouse::ExternalTables &external_tables) {
	SetOutputSettings(query);
	LoggedCall(context, query.GetText(), [&] { GetClient().BeginSelectWithExternalData(query, external_tables); });
}

void ClickHouseConnection::Insert(optional_ptr<ClientContext> context, const std::string &table,
                                  const clickhouse::Block &block) {
	LoggedCall(context, absl::StrCat("INSERT INTO ", table, " (", block.GetRowCount(), " rows)"),
	           [&] { GetClient().Insert(table, block); });
}

std::optional<clickhouse::Block> ClickHouseConnection::NextBlock() {
	TaskScheduler::BlockingScope blocking;
	return GetClient().NextBlock();
}

void ClickHouseConnection::Ping() {
	TaskScheduler::BlockingScope blocking;
	GetClient().Ping();
}

void ClickHouseConnection::ThrowError(const char *op, const std::string &sql, const std::exception &error) {
	throw IOException("ClickHouse error %s: %s\nSQL: %s", op, error.what(), sql);
}

static std::atomic<bool> clickhouse_connection_cache_enabled {true};

void ClickHouseConnection::SetConnectionCache(bool enabled) {
	clickhouse_connection_cache_enabled.store(enabled, std::memory_order_relaxed);
}

bool ClickHouseConnection::ConnectionCacheEnabled() {
	return clickhouse_connection_cache_enabled.load(std::memory_order_relaxed);
}

} // namespace duckdb
