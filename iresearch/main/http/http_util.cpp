#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/hash_functions.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_file_opener.hpp"
#include "iresearch/main/http/http_util.hpp"
#include "iresearch/main/http/http_retry_budget.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

namespace duckdb {

HTTPParams::~HTTPParams() {
}

idx_t HTTPParams::GetTransportReuseDomain() const {
	return transport_reuse_domain;
}

void HTTPParams::SetTransportReuseDomain(idx_t transport_reuse_domain_p) {
	transport_reuse_domain = transport_reuse_domain_p;
}

uint64_t HTTPParams::BodyDeadlineMs(idx_t bytes) const {
	static constexpr uint64_t MIN_BYTES_PER_SECOND = 1ULL << 20;
	return (timeout + bytes / MIN_BYTES_PER_SECOND) * 1000 + timeout_usec / 1000;
}

HTTPHeaders::HTTPHeaders(DatabaseInstance &db) {
	headers.insert({"User-Agent", absl::StrCat(db.config.UserAgent(), " ", DuckDB::SourceID())});
}

HTTPHeaders::~HTTPHeaders() = default;

void HTTPHeaders::Insert(std::string key, std::string value) {
	headers.insert(std::make_pair(std::move(key), std::move(value)));
}

void HTTPHeaders::Append(std::string key, std::string value) {
	auto entry = headers.find(key);
	if (entry == headers.end()) {
		headers.insert(std::make_pair(std::move(key), std::move(value)));
		return;
	}
	auto repeated_entry = repeated_headers.find(key);
	if (repeated_entry == repeated_headers.end()) {
		repeated_headers.insert(std::make_pair(std::move(key), header_values_t {entry->second, std::move(value)}));
	} else {
		repeated_entry->second.push_back(std::move(value));
	}
}

bool HTTPHeaders::HasHeader(std::string_view key) const {
	return headers.contains(key);
}

const std::string &HTTPHeaders::GetHeaderValue(std::string_view key) const {
	auto entry = headers.find(key);
	if (entry == headers.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Header value not found"));
	}
	return entry->second;
}

std::span<const std::string> HTTPHeaders::GetHeaderValues(std::string_view key) const {
	auto repeated_entry = repeated_headers.find(key);
	if (repeated_entry != repeated_headers.end()) {
		return repeated_entry->second;
	}
	return {&GetHeaderValue(key), 1};
}

HTTPResponse::HTTPResponse(HTTPStatusCode code) : status(code) {
}

HTTPResponse::~HTTPResponse() = default;

bool HTTPResponse::HasHeader(std::string_view key) const {
	return headers.HasHeader(key);
}

const std::string &HTTPResponse::GetHeaderValue(std::string_view key) const {
	return headers.GetHeaderValue(key);
}

bool HTTPResponse::Success() const {
	return success;
}

bool HTTPResponse::HasRequestError() const {
	return !request_error.empty();
}

const std::string &HTTPResponse::GetRequestError() const {
	return request_error;
}

const std::string &HTTPResponse::GetError() const {
	return request_error.empty() ? reason : request_error;
}

HTTPUtil::HTTPUtil() {
}

HTTPUtil &HTTPUtil::Get(DatabaseInstance &db) {
	return db.config.GetHTTPUtil();
}

std::string HTTPUtil::GetName() const {
	return "none";
}

HTTPTransportReusePolicy HTTPUtil::GetTransportReusePolicy() const {
	return HTTPTransportReusePolicy::EPHEMERAL;
}

bool HTTPResponse::ShouldRetry() const {
	if (HasRequestError()) {
		// request errors are eligible for retry
		return true;
	}
	switch (status) {
	case HTTPStatusCode::RequestTimeout_408:
	case HTTPStatusCode::ImATeapot_418:
	case HTTPStatusCode::TooManyRequests_429:
	case HTTPStatusCode::InternalServerError_500:
	case HTTPStatusCode::BadGateway_502:
	case HTTPStatusCode::ServiceUnavailable_503:
	case HTTPStatusCode::GatewayTimeout_504:
		return true;
	default:
		return false;
	}
}

bool HTTPUtil::IsIdempotent(RequestType type) {
	return type != RequestType::POST_REQUEST;
}

bool HTTPUtil::ShouldRetry(const BaseRequest &request, const HTTPResponse &response) {
	return response.ShouldRetry();
}

std::unique_ptr<HTTPResponse> HTTPUtil::Request(BaseRequest &request) {
	std::unique_ptr<HTTPClient> client;
	return Request(request, client);
}

std::unique_ptr<HTTPResponse> HTTPUtil::Request(BaseRequest &request, std::unique_ptr<HTTPClient> &client) {
	auto response = SendRequest(request, client);
	if (!response) {
		auto method = magic_enum::enum_name(request.type);
		throw IOException("HTTP provider returned no response for HTTP %s to '%s'", method, request.url);
	}
	return response;
}

BaseRequest::BaseRequest(RequestType type, const std::string &url, const HTTPHeaders &headers, HTTPParams &params)
    : type(type), url(url), headers(MergeHeaders(headers, params)), params(params) {
	HTTPUtil::DecomposeURL(url, path, proto_host_port);
}

BaseRequest::~BaseRequest() = default;
GetRequestInfo::~GetRequestInfo() = default;
BodyRequestInfo::~BodyRequestInfo() = default;
PutRequestInfo::~PutRequestInfo() = default;
PatchRequestInfo::~PatchRequestInfo() = default;
HeadRequestInfo::~HeadRequestInfo() = default;
DeleteRequestInfo::~DeleteRequestInfo() = default;
PostRequestInfo::~PostRequestInfo() = default;

BodyRequestInfo::BodyRequestInfo(RequestType type, const std::string &path, const HTTPHeaders &headers, HTTPParams &params,
                                 std::span<const HTTPBodyPiece> body, const std::string &content_type)
    : BaseRequest(type, path, headers, params), buffer_in(nullptr), buffer_in_len(0), content_type(content_type) {
	for (auto &piece : body) {
		buffer_in_len += piece.size;
	}
	if (body.size() == 1) {
		buffer_in = body.front().data;
	} else if (body.size() > 1) {
		pieces = body;
	}
	request_body_length = buffer_in_len;
}

idx_t HTTPBodyReader::Read(data_ptr_t buffer, idx_t count) {
	idx_t read = 0;
	while (read < count && piece < pieces.size()) {
		auto &current = pieces[piece];
		auto chunk = MinValue<idx_t>(count - read, current.size - offset);
		memcpy(buffer + read, current.data + offset, chunk);
		read += chunk;
		offset += chunk;
		if (offset == current.size) {
			piece++;
			offset = 0;
		}
	}
	return read;
}

bool HTTPBodyReader::Seek(idx_t position) {
	piece = 0;
	while (piece < pieces.size() && position >= pieces[piece].size) {
		position -= pieces[piece].size;
		piece++;
	}
	offset = position;
	return position == 0 || piece < pieces.size();
}

std::unique_ptr<HTTPClient> HTTPUtil::InitializeClient(HTTPParams &http_params, const std::string &proto_host_port) {
	return nullptr;
}

std::unique_ptr<HTTPClient> HTTPUtil::InitializeClientExtended(HTTPParams &http_params, const std::string &proto_host_port,
                                                          const HTTPClientInitializationOptions &) {
	return InitializeClient(http_params, proto_host_port);
}

void HTTPUtil::CloseClient(std::unique_ptr<HTTPClient> &&) {
	// default: no-op, client is destroyed
}

std::unique_ptr<HTTPClient> HTTPUtil::InitializeClientWithPolicy(BaseRequest &request, HTTPClientCachePolicy cache_policy) {
	HTTPClientInitializationOptions options;
	options.cache_policy = cache_policy;
	return InitializeClientExtended(request.params, request.proto_host_port, options);
}

std::unique_ptr<HTTPResponse> HTTPUtil::SendRequestOnce(BaseRequest &request, HTTPClient &client,
                                                   HTTPClientCachePolicy initial_cache_policy,
                                                   HTTPClientCachePolicy &retry_cache_policy) {
	retry_cache_policy = initial_cache_policy;

	// When logging is enabled, we collect request timings
	if (request.params.logger) {
		request.have_request_timing = request.params.logger->ShouldLog(HTTPLogType::NAME, HTTPLogType::LEVEL);
	}

	std::unique_ptr<HTTPResponse> response;
	try {
		request.request_system_start = Timestamp::GetCurrentTimestamp();
		request.request_monotonic_start = TimePoint::Tick();
		response = client.Request(request);
	} catch (...) {
		retry_cache_policy = HTTPClientCachePolicy::BYPASS_CACHE;
		request.request_monotonic_end = TimePoint::Tick();
		LogRequest(request, nullptr);
		throw;
	}
	if (!response || response->HasRequestError()) {
		retry_cache_policy = HTTPClientCachePolicy::BYPASS_CACHE;
	}
	request.request_monotonic_end = TimePoint::Tick();
	LogRequest(request, response ? response.get() : nullptr);
	return response;
}

std::unique_ptr<HTTPResponse> HTTPUtil::SendRequest(BaseRequest &request, std::unique_ptr<HTTPClient> &client) {
	TaskScheduler::BlockingScope blocking;
	const auto initial_cache_policy =
	    request.params.transport_manager ? HTTPClientCachePolicy::BYPASS_CACHE : HTTPClientCachePolicy::DEFAULT;
	if (!client) {
		if (initial_cache_policy == HTTPClientCachePolicy::BYPASS_CACHE) {
			client = InitializeClientWithPolicy(request, initial_cache_policy);
		} else {
			client = InitializeClient(request.params, request.proto_host_port);
		}
		if (!client) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("HTTP provider '", GetName(), "' has no HTTP client for '", request.url,
			                        "', no HTTP request can be performed. Load an extension that provides one (such as "
			                        "httpfs), or build with ENABLE_BUILTIN_HTTPLIB=ON"));
		}
	}

	auto retry_cache_policy = initial_cache_policy;
	return RunRequestWithRetry(
	    [&]() { return SendRequestOnce(request, *client, initial_cache_policy, retry_cache_policy); }, request,
	    [&]() {
		    client.reset();
		    client = InitializeClientWithPolicy(request, retry_cache_policy);
		    if (!client) {
			    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("HTTP provider returned a null client during retry"));
		    }
	    });
}

void HTTPUtil::LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response) {
	if (!request.params.logger || !request.params.logger->ShouldLog(HTTPLogType::NAME, HTTPLogType::LEVEL)) {
		return;
	}
	auto log_string = HTTPLogType::ConstructLogMessage(request, response);
	request.params.logger->WriteLog(HTTPLogType::NAME, HTTPLogType::LEVEL, log_string);
}

void HTTPUtil::ParseHTTPProxyHost(std::string &proxy_value, std::string &hostname_out, idx_t &port_out, idx_t default_port) {
	const auto sanitized_proxy_value = absl::StripPrefix(proxy_value, "http://");
	std::vector<std::string_view> proxy_split = absl::StrSplit(sanitized_proxy_value, ":", absl::SkipEmpty());
	if (proxy_split.size() <= 1) {
		hostname_out = proxy_split.empty() ? sanitized_proxy_value : proxy_split[0];
		port_out = default_port;
	} else if (proxy_split.size() == 2) {
		idx_t port;
		if (!TryCast::Operation<string_t, idx_t>(proxy_split[1], port, false)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Failed to parse port from http_proxy '", proxy_value, "'"));
		}
		hostname_out = proxy_split[0];
		port_out = port;
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Failed to parse http_proxy '", proxy_value, "' into a host and port"));
	}
}

namespace {

enum class URISchemeType { HTTP, HTTPS, NONE, OTHER };

struct URISchemeDetectionResult {
	std::string lower_scheme;
	URISchemeType scheme_type = URISchemeType::NONE;
};

bool IsValidSchemeChar(char c) {
	return std::isalnum(static_cast<unsigned char>(c)) || c == '+' || c == '.' || c == '-';
}

//! See https://datatracker.ietf.org/doc/html/rfc3986#section-3.1
URISchemeDetectionResult DetectURIScheme(const std::string &uri) {
	URISchemeDetectionResult result;
	auto colon_pos = uri.find(':');

	// No colon or it's before any non-scheme content
	if (colon_pos == std::string::npos || colon_pos == 0) {
		result.lower_scheme = "";
		result.scheme_type = URISchemeType::NONE;
		return result;
	}

	if (!std::isalpha(static_cast<unsigned char>(uri[0]))) {
		//! Scheme names consist of a sequence of characters beginning with a letter
		result.lower_scheme = "";
		result.scheme_type = URISchemeType::NONE;
		return result;
	}

	// Validate scheme characters
	for (size_t i = 1; i < colon_pos; ++i) {
		if (!IsValidSchemeChar(uri[i])) {
			//! Scheme can't contain this character, assume the URI has no scheme
			result.lower_scheme = "";
			result.scheme_type = URISchemeType::NONE;
			return result;
		}
	}

	std::string scheme = uri.substr(0, colon_pos);
	result.lower_scheme = absl::AsciiStrToLower(scheme);

	if (result.lower_scheme == "http") {
		result.scheme_type = URISchemeType::HTTP;
		return result;
	}
	if (result.lower_scheme == "https") {
		result.scheme_type = URISchemeType::HTTPS;
		return result;
	}
	result.scheme_type = URISchemeType::OTHER;
	return result;
}

} // namespace

void HTTPUtil::DecomposeURL(const std::string &input, std::string &path_out, std::string &proto_host_port_out) {
	auto detection_result = DetectURIScheme(input);
	std::string prefixed_url;
	std::string_view url = input;
	if (detection_result.scheme_type == URISchemeType::NONE) {
		//! Assume it's HTTP
		prefixed_url = absl::StrCat("http://", input);
		url = prefixed_url;
	}

	auto slash_pos = url.find('/', 8);
	if (slash_pos == std::string::npos) {
		throw IOException("URL needs to contain a '/' after the host");
	}
	proto_host_port_out = url.substr(0, slash_pos);

	path_out = url.substr(slash_pos);

	if (path_out.empty()) {
		throw IOException("URL needs to contain a path");
	}
}

// Retry eligible requests using an operation-local budget and the existing transport retry hook.
std::unique_ptr<HTTPResponse>
HTTPUtil::RunRequestWithRetry(const std::function<std::unique_ptr<HTTPResponse>(void)> &on_request,
                              const BaseRequest &request, const std::function<void(void)> &retry_cb) {
	auto &params = request.params;
	HTTPRetryBudget local_retry_budget(params);
	auto retry_budget = request.retry_budget;
	if (!retry_budget) {
		retry_budget = local_retry_budget;
	}

	std::unique_ptr<HTTPResponse> response;
	std::exception_ptr caught_e;
	std::string exception_error;
	bool should_retry = false;
	retry_budget->Run(
	    [&]() {
		    response.reset();
		    caught_e = nullptr;
		    exception_error.clear();
		    std::string caught_status;
		    std::string caught_retry_after;
		    try {
			    response = on_request();
			    if (response) {
				    response->url = request.url;
			    }
		    } catch (IOException &e) {
			    exception_error = e.what();
			    caught_e = std::current_exception();
		    } catch (HTTPException &e) {
			    exception_error = e.what();
			    caught_e = std::current_exception();
			    // Handlers turn error statuses into exceptions; recover the throttle information.
			    ErrorData error_data(e);
			    auto entry = error_data.ExtraInfo().find("status_code");
			    if (entry != error_data.ExtraInfo().end()) {
				    caught_status = entry->second;
			    }
			    auto retry_entry = error_data.ExtraInfo().find("header_Retry-After");
			    if (retry_entry != error_data.ExtraInfo().end()) {
				    caught_retry_after = retry_entry->second;
			    }
		    }

		    // Request errors and caught exceptions are eligible without a response status.
		    should_retry = !response || params.http_util.ShouldRetry(request, *response);
		    if (!should_retry) {
			    auto response_code = static_cast<uint16_t>(response->status);
			    response->success = (response_code >= 200 && response_code < 300) ||
			                        response->status == HTTPStatusCode::NotModified_304;
			    return HTTPRetryDecision::Finish();
		    }
		    if (!HTTPUtil::IsIdempotent(request.type) && !(response && response->unsent)) {
			    return HTTPRetryDecision::Finish();
		    }
		    const bool throttled = (response && (response->status == HTTPStatusCode::TooManyRequests_429 ||
		                                         response->status == HTTPStatusCode::ServiceUnavailable_503)) ||
		                           caught_status == "429" || caught_status == "503";
		    if (throttled) {
			    if (response && response->headers.HasHeader("Retry-After")) {
				    caught_retry_after = response->headers.GetHeaderValue("Retry-After");
			    }
			    return HTTPRetryDecision::Throttled(caught_retry_after);
		    }
		    return HTTPRetryDecision::Retry();
	    },
	    retry_cb);

	if (!should_retry) {
		return response;
	}
	if (request.try_request) {
		if (!response) {
			response = std::make_unique<HTTPResponse>(HTTPStatusCode::INVALID);
			response->request_error = exception_error.empty() ? "Unknown error" : std::move(exception_error);
		}
		response->success = false;
		return response;
	}
	auto method = magic_enum::enum_name(request.type);
	if (caught_e) {
		std::rethrow_exception(caught_e);
	}
	if (response && !response->HasRequestError()) {
		throw HTTPException(*response, "Request returned HTTP %d for HTTP %s to '%s'",
		                    static_cast<int>(response->status), method, request.url);
	}
	std::string error = response ? response->GetError() : "Unknown error";
	throw IOException("%s error for HTTP %s to '%s'", error, method, request.url);
}

void HTTPParams::Initialize(optional_ptr<FileOpener> opener) {
	auto db = FileOpener::TryGetDatabase(opener);
	if (db) {
		auto &http_proxy_setting = db->config.options.http_proxy;
		if (!http_proxy_setting.empty()) {
			idx_t port;
			std::string host;
			HTTPUtil::ParseHTTPProxyHost(http_proxy_setting, host, port);
			http_proxy = host;
			http_proxy_port = port;
		}
		FileOpener::TryGetCurrentSetting(opener, HTTPProxyUsernameSetting::Name, http_proxy_username, nullptr);
		FileOpener::TryGetCurrentSetting(opener, HTTPProxyPasswordSetting::Name, http_proxy_password, nullptr);
	}

	auto client_context = FileOpener::TryGetClientContext(opener);
	if (client_context) {
		logger = client_context->logger;
	} else if (db) {
		logger = db->GetLogManager().GlobalLoggerReference();
	}
}

std::unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(DatabaseInstance &db, const std::string &url) {
	DatabaseFileOpener opener(db);
	FileOpenerInfo info;
	info.file_path = url;
	return InitializeParameters(&opener, &info);
}

std::unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(ClientContext &context, const std::string &url) {
	ClientContextFileOpener opener(context);
	FileOpenerInfo info;
	info.file_path = url;
	return InitializeParameters(&opener, &info);
}

std::unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(optional_ptr<FileOpener> opener,
                                                      optional_ptr<FileOpenerInfo> info) {
	auto result = std::make_unique<HTTPParams>(*this);
	result->Initialize(opener);
	return result;
}

std::unique_ptr<HTTPResponse> HTTPClient::Request(BaseRequest &request) {
	switch (request.type) {
	case RequestType::GET_REQUEST:
		return Get(request.Cast<GetRequestInfo>());
	case RequestType::PUT_REQUEST:
		return Put(request.Cast<PutRequestInfo>());
	case RequestType::HEAD_REQUEST:
		return Head(request.Cast<HeadRequestInfo>());
	case RequestType::DELETE_REQUEST:
		return Delete(request.Cast<DeleteRequestInfo>());
	case RequestType::POST_REQUEST:
		return Post(request.Cast<PostRequestInfo>());
	case RequestType::OPTIONS_REQUEST:
		return Options(request.Cast<OptionsRequestInfo>());
	case RequestType::PATCH_REQUEST:
		return Patch(request.Cast<PatchRequestInfo>());
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported request type"));
	}
}

bool HTTPClient::CanReuse(const HTTPParams &) const {
	return false;
}

std::string HTTPUtil::CreateSignatureV4(EncryptionUtil &encryption_util, const SignatureV4Params &sig_params) {
	hash_bytes canonical_request_hash;
	hash_str canonical_request_hash_str;
	sha256(encryption_util, const_data_ptr_cast(sig_params.canonical_request.data()),
	       sig_params.canonical_request.length(), canonical_request_hash);
	hex256(canonical_request_hash, canonical_request_hash_str);

	auto string_to_sign =
	    absl::StrCat("AWS4-HMAC-SHA256\n", sig_params.datetime_now, "\n", sig_params.credential_scope, "\n",
	                 std::string_view(const_char_ptr_cast(canonical_request_hash_str), sizeof(hash_str)));
	hash_bytes k_date, k_region, k_service, signing_key, signature;
	auto sign_key = absl::StrCat("AWS4", sig_params.secret_access_key);
	hmac256(encryption_util, sig_params.date_now, const_data_ptr_cast(sign_key.data()), sign_key.length(), k_date);
	hmac256(encryption_util, sig_params.region, k_date, k_region);
	hmac256(encryption_util, sig_params.service, k_region, k_service);
	hmac256(encryption_util, "aws4_request", k_service, signing_key);
	hmac256(encryption_util, string_to_sign, signing_key, signature);

	hash_str signature_str;
	hex256(signature, signature_str);
	return std::string(const_char_ptr_cast(signature_str), sizeof(hash_str));
}

} // namespace duckdb
