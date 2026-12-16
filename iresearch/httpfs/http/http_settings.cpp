#include "iresearch/httpfs/http/http_settings.hpp"

#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

#ifndef EMSCRIPTEN
#include "iresearch/httpfs/http/httpfs_curl_client.hpp"
#endif

namespace duckdb {

static bool ConnectionCachingEnabled(const DBConfig &config) {
	Value current_value;
	if (config.TryGetCurrentSetting(HttpfsConnectionCachingSetting::Name, current_value)) {
		return BooleanValue::Get(current_value);
	}
	return true;
}

Value HttpTimeoutSetting::GetDefault() {
	return Value::UBIGINT(HTTPParams::DEFAULT_TIMEOUT_SECONDS);
}

Value HttpConnectTimeoutMsSetting::GetDefault() {
	return Value::UBIGINT(HTTPParams::DEFAULT_CONNECT_TIMEOUT_MS);
}

Value HttpRetriesSetting::GetDefault() {
	return Value::UBIGINT(HTTPParams::DEFAULT_RETRIES);
}

Value HttpRetryWaitMsSetting::GetDefault() {
	return Value::UBIGINT(HTTPParams::DEFAULT_RETRY_WAIT_MS);
}

Value HttpRetryBackoffSetting::GetDefault() {
	return Value(HTTPParams::DEFAULT_RETRY_BACKOFF);
}

Value HttpKeepAliveSetting::GetDefault() {
	return Value(HTTPParams::DEFAULT_KEEP_ALIVE);
}

Value ExtraHttpHeadersSetting::GetDefault() {
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, {}, {});
}

void CaCertFileSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (parameter.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("NULL is not a valid option for ca_cert_file"));
	}
	auto value = StringValue::Get(parameter);
	if (value.empty()) {
		parameter = Value("");
		return;
	}
	LocalFileSystem fs;
	if (!info.context) {
		parameter = Value(fs.CanonicalizePath(value, nullptr));
		return;
	}
	ClientContextFileOpener opener(*info.context);
	parameter = Value(fs.CanonicalizePath(value, opener));
}

void ExtraHttpHeadersSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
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

void HttpfsConnectionCachingSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
#ifndef EMSCRIPTEN
	auto &http_util = info.config.GetHTTPUtil();
	if (http_util.GetName() == "HTTPFS-Curl") {
		info.config.SetHTTPUtil(std::make_shared<HTTPFSCurlUtil>(BooleanValue::Get(parameter)));
	}
#endif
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
