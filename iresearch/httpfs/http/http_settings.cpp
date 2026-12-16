#include "iresearch/httpfs/http/http_settings.hpp"

#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/config.hpp"

#ifndef EMSCRIPTEN
#include "iresearch/httpfs/http/httpfs_curl_client.hpp"
#endif

namespace duckdb {

static void RequireGlobalScope(SetScope scope, const char *setting) {
	if (scope == SetScope::SESSION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM), ERR_MSG(setting, " can only be set globally"));
	}
}

static bool ConnectionCachingEnabled(const DBConfig &config) {
	Value current_value;
	if (config.TryGetCurrentSetting("httpfs_connection_caching", current_value)) {
		return BooleanValue::Get(current_value);
	}
	return true;
}

static void SetCACertFile(ClientContext &context, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("NULL is not a valid option for ca_cert_file"));
	}
	auto value = StringValue::Get(parameter);
	if (value.empty()) {
		parameter = Value("");
		return;
	}
	LocalFileSystem fs;
	ClientContextFileOpener opener(context);
	parameter = Value(fs.CanonicalizePath(value, opener));
}

static void SetExtraHTTPHeaders(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("NULL is not a valid option for extra_http_headers"));
	}
	for (const auto &entry : MapValue::GetChildren(parameter)) {
		auto key_value = StructValue::GetChildren(entry);
		if (key_value[1].IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("extra_http_headers value for \"", key_value[0].GetValue<std::string>(),
			                        "\" must not be NULL"));
		}
	}
}

static void SetHTTPConnectionCaching(ClientContext &context, SetScope scope, Value &parameter) {
	RequireGlobalScope(scope, "httpfs_connection_caching");
#ifndef EMSCRIPTEN
	auto &config = DBConfig::GetConfig(context);
	auto &http_util = config.GetHTTPUtil();
	if (http_util.GetName() == "HTTPFS-Curl") {
		config.SetHTTPUtil(std::make_shared<HTTPFSCurlUtil>(BooleanValue::Get(parameter)));
	}
#endif
}

void HTTPSettings::Register(DBConfig &config) {
	config.AddExtensionOption("http_timeout",
	                          "HTTP timeout read/write/connection/retry (in seconds); a ranged read fails after this "
	                          "many seconds plus one per MiB it asks for",
	                          LogicalType::UBIGINT, Value::UBIGINT(HTTPParams::DEFAULT_TIMEOUT_SECONDS));
	config.AddExtensionOption("http_connect_timeout_ms",
	                          "How long connecting to an HTTP server, TLS included, may take before the request is "
	                          "retried (in milliseconds); never longer than http_timeout",
	                          LogicalType::UBIGINT, Value::UBIGINT(HTTPParams::DEFAULT_CONNECT_TIMEOUT_MS));
	config.AddExtensionOption("http_retries", "HTTP retries on I/O error", LogicalType::UBIGINT,
	                          Value::UBIGINT(HTTPParams::DEFAULT_RETRIES));
	config.AddExtensionOption("http_retry_wait_ms", "Time between retries", LogicalType::UBIGINT,
	                          Value::UBIGINT(HTTPParams::DEFAULT_RETRY_WAIT_MS));
	config.AddExtensionOption("http_retry_backoff", "Backoff factor for exponentially increasing retry wait time",
	                          LogicalType::FLOAT, Value(HTTPParams::DEFAULT_RETRY_BACKOFF));
	config.AddExtensionOption(
	    "http_keep_alive",
	    "Keep alive connections. Setting this to false can help when running into connection failures",
	    LogicalType::BOOLEAN, Value(HTTPParams::DEFAULT_KEEP_ALIVE));
	config.AddExtensionOption("extra_http_headers", "Extra HTTP headers added to every request",
	                          LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
	                          Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, {}, {}), SetExtraHTTPHeaders,
	                          SetScope::GLOBAL);
	config.AddExtensionOption("force_download", "Forces upfront download of file", LogicalType::BOOLEAN, Value(false));
	config.AddExtensionOption("force_download_threshold",
	                          "Forces upfront download of files smaller than the given size in bytes",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("auto_fallback_to_full_download",
	                          "Allows automatically falling back to full file downloads when possible.",
	                          LogicalType::BOOLEAN, Value(true));
	config.AddExtensionOption("allow_asterisks_in_http_paths", "Allow '*' character in URLs users can query",
	                          LogicalType::BOOLEAN, Value(false));
	config.AddExtensionOption("enable_curl_server_cert_verification",
	                          "Enable server side certificate verification for CURL backend.", LogicalType::BOOLEAN,
	                          Value(true));
	config.AddExtensionOption("enable_server_cert_verification", "Enable server side certificate verification.",
	                          LogicalType::BOOLEAN, Value(false));
	config.AddExtensionOption("ca_cert_file", "Path to a custom certificate file for self-signed certificates.",
	                          LogicalType::VARCHAR, Value(""), SetCACertFile);
	config.AddExtensionOption("unsafe_disable_etag_checks", "Disable checks on ETag consistency", LogicalType::BOOLEAN,
	                          Value(false));
	config.AddExtensionOption("hf_max_per_page", "Debug option to limit number of items returned in list requests",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("httpfs_connection_caching", "Enable connection caching for HTTP requests",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true), SetHTTPConnectionCaching, SetScope::GLOBAL);
}

void HTTPSettings::Initialize(DBConfig &config) {
	auto &http_util = config.GetHTTPUtil();
	if (http_util.GetName() == "WasmHTTPUtils") {
		return;
	}
#ifndef EMSCRIPTEN
	config.SetHTTPUtil(std::make_shared<HTTPFSCurlUtil>(ConnectionCachingEnabled(config)));
#else
	config.SetHTTPUtil(std::make_shared<HTTPFSUtil>());
#endif
}

} // namespace duckdb
