//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/http/http_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/encryption_state.hpp"
#include "iresearch/common/enums/http_status_code.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/time_point.hpp"
#include <absl/base/attributes.h>
#include <functional>
#include <magic_enum/magic_enum.hpp>
#include <span>

namespace duckdb {
class DatabaseInstance;
class Logger;
class HTTPUtil;
class HTTPRetryBudget;
class HTTPTransportManager;
class HTTPTransportManagerState;
class FileOpener;
struct FileOpenerInfo;

struct HTTPParams {
	explicit HTTPParams(HTTPUtil &http_util) : http_util(http_util) {
	}
	virtual ~HTTPParams();

	static constexpr uint64_t DEFAULT_TIMEOUT_SECONDS = 30; // 30 sec
	static constexpr uint64_t DEFAULT_CONNECT_TIMEOUT_MS = 2000;
	static constexpr uint64_t DEFAULT_RETRIES = 3;
	static constexpr uint64_t DEFAULT_RETRY_WAIT_MS = 100;
	static constexpr float DEFAULT_RETRY_BACKOFF = 4;
	static constexpr bool DEFAULT_KEEP_ALIVE = true;

	uint64_t timeout = DEFAULT_TIMEOUT_SECONDS; // seconds component of a timeout
	uint64_t timeout_usec = 0;                  // usec component of a timeout
	//! How long connecting, TLS included, may take before the request fails as never sent and is retried
	uint64_t connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
	uint64_t retries = DEFAULT_RETRIES;
	uint64_t retry_wait_ms = DEFAULT_RETRY_WAIT_MS;
	float retry_backoff = DEFAULT_RETRY_BACKOFF;
	bool keep_alive = DEFAULT_KEEP_ALIVE;
	bool follow_location = true;
	bool override_verify_ssl = false;
	bool verify_ssl = true;

	std::string http_proxy;
	idx_t http_proxy_port = 0;
	std::string http_proxy_username;
	std::string http_proxy_password;
	irs::containers::NodeHashMap<std::string, std::string> extra_headers;
	HTTPUtil &http_util;
	std::shared_ptr<Logger> logger;

public:
	void Initialize(optional_ptr<FileOpener> opener);
	DUCKDB_API idx_t GetTransportReuseDomain() const;
	//! The milliseconds a response body of [bytes] bytes may take before its request fails as stalled: the timeout
	//! plus the time the bytes take at the slowest rate a healthy transfer has
	DUCKDB_API uint64_t BodyDeadlineMs(idx_t bytes) const;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	//! Adds a provider-specific partition to the manager's reuse key.
	DUCKDB_API void SetTransportReuseDomain(idx_t transport_reuse_domain);

private:
	friend class HTTPUtil;
	friend class HTTPTransportManager;

	//! Manager borrowed from the owning DatabaseInstance.
	optional_ptr<HTTPTransportManager> transport_manager;
	//! Provider publication captured by the creating manager session.
	optional_ptr<HTTPTransportManagerState> transport_state;
	//! Manager-issued identity used for session-local reuse.
	idx_t transport_session_id = DConstants::INVALID_INDEX;
	//! Provider-issued identity for transport-compatible parameters.
	idx_t transport_reuse_domain = 0;
};

struct SignatureV4Params {
	std::string canonical_request;
	std::string credential_scope;
	std::string region;
	std::string service;
	std::string secret_access_key;
	std::string date_now;
	std::string datetime_now;
};

enum class RequestType : uint8_t {
	GET_REQUEST,
	PUT_REQUEST,
	HEAD_REQUEST,
	DELETE_REQUEST,
	POST_REQUEST,
	OPTIONS_REQUEST,
	PATCH_REQUEST
};

enum class HTTPClientCachePolicy : uint8_t { DEFAULT, BYPASS_CACHE };

struct HTTPClientInitializationOptions {
	HTTPClientCachePolicy cache_policy = HTTPClientCachePolicy::DEFAULT;
};

struct HTTPHeaders {
	using header_values_t = std::vector<std::string>;
	using header_map_t = case_insensitive_map_t<std::string>;

public:
	HTTPHeaders() = default;
	explicit HTTPHeaders(DatabaseInstance &db);
	DUCKDB_API ~HTTPHeaders();

	void Insert(std::string key, std::string value);
	//! Append another field line without combining its value.
	void Append(std::string key, std::string value);
	bool HasHeader(std::string_view key) const;
	//! Return the first field value.
	const std::string &GetHeaderValue(std::string_view key) const ABSL_ATTRIBUTE_LIFETIME_BOUND;
	std::span<const std::string> GetHeaderValues(std::string_view key) const ABSL_ATTRIBUTE_LIFETIME_BOUND;

	header_map_t::iterator begin() { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::iterator end() { // NOLINT: match stl API
		return headers.end();
	}
	header_map_t::const_iterator begin() const { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::const_iterator end() const { // NOLINT: match stl API
		return headers.end();
	}
	header_map_t::const_iterator cbegin() const { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::const_iterator cend() const { // NOLINT: match stl API
		return headers.end();
	}
	header_map_t::mapped_type &operator[](const header_map_t::key_type &key) {
		return headers[key];
	}

private:
	header_map_t headers;
	//! HTTP responses can contain multiple field lines with the same name (i.e., Cache-Control).
	case_insensitive_map_t<header_values_t> repeated_headers;
};

struct HTTPResponse {
	explicit HTTPResponse(HTTPStatusCode code);
	DUCKDB_API ~HTTPResponse();

	HTTPStatusCode status;
	std::string url;
	std::string body;
	std::string request_error;
	//! Whether the request failed before any of it reached the server, so retrying it repeats nothing
	bool unsent = false;
	std::string reason;
	HTTPHeaders headers;
	bool success = true;

public:
	bool HasHeader(std::string_view key) const;
	const std::string &GetHeaderValue(std::string_view key) const ABSL_ATTRIBUTE_LIFETIME_BOUND;

	bool Success() const;

	bool HasRequestError() const;
	const std::string &GetRequestError() const;
	const std::string &GetError() const;

	bool ShouldRetry() const;
};

struct BaseRequest {
	BaseRequest(RequestType type, const std::string &url, const HTTPHeaders &headers, HTTPParams &params);
	// Non-virtual on purpose: these types carry no vtable and are only destroyed as their concrete
	// stack type, so keeping the dtor non-virtual preserves object layout / ABI.
	DUCKDB_API ~BaseRequest();

	RequestType type;
	std::string url;
	std::string path;
	std::string proto_host_port;
	HTTPHeaders headers;
	HTTPParams &params;
	//! Whether or not to return failed requests (instead of throwing)
	bool try_request = false;
	//! Borrowed operation-local budget; it must outlive all participating requests.
	optional_ptr<HTTPRetryBudget> retry_budget;

	//! Requests will optionally contain their timings
	bool have_request_timing = false;
	// System clock start timestamp
	timestamp_t request_system_start;
	// Monotonic clock start and end timestamp
	TimePoint request_monotonic_start;
	TimePoint request_monotonic_end;
	//! Request body size in bytes (the Content-Length we send). Only set for PUT/POST.
	idx_t request_body_length = 0;

	//! Optional per-request network measurements, populated by clients that measure them.
	bool have_time_to_fst_byte = false;
	double time_to_fst_byte_sec = 0;
	idx_t bytes_received = 0;

	template <class TARGET>
	TARGET &Cast() {
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		return reinterpret_cast<const TARGET &>(*this);
	}

	static HTTPHeaders MergeHeaders(const HTTPHeaders &headers, HTTPParams &params) {
		HTTPHeaders result = headers;
		for (const auto &header : params.extra_headers) {
			result.Insert(header.first, header.second);
		}
		return result;
	}
};

struct GetRequestInfo : public BaseRequest {
	GetRequestInfo(const std::string &url, const HTTPHeaders &headers, HTTPParams &params,
	               std::function<bool(const HTTPResponse &response)> response_handler_p,
	               std::function<bool(const_data_ptr_t data, idx_t data_length)> content_handler_p)
	    : BaseRequest(RequestType::GET_REQUEST, url, headers, params), content_handler(std::move(content_handler_p)),
	      response_handler(std::move(response_handler_p)) {
	}

	DUCKDB_API ~GetRequestInfo();

	std::function<bool(const_data_ptr_t data, idx_t data_length)> content_handler;
	std::function<bool(const HTTPResponse &response)> response_handler;
	//! The bytes the response body has when the request asks for a range, which bounds how long it may take (see
	//! HTTPParams::BodyDeadlineMs); 0 leaves the request without a deadline
	idx_t expected_bytes = 0;
};

struct HTTPBodyPiece {
	const_data_ptr_t data = nullptr;
	idx_t size = 0;
};

class HTTPBodyReader {
public:
	explicit HTTPBodyReader(std::span<const HTTPBodyPiece> pieces_p) : pieces(pieces_p) {
	}

	DUCKDB_API idx_t Read(data_ptr_t buffer, idx_t count);
	DUCKDB_API bool Seek(idx_t position);

private:
	std::span<const HTTPBodyPiece> pieces;
	idx_t piece = 0;
	idx_t offset = 0;
};

struct BodyRequestInfo : public BaseRequest {
	BodyRequestInfo(RequestType type, const std::string &path, const HTTPHeaders &headers, HTTPParams &params,
	                const_data_ptr_t buffer_in, idx_t buffer_in_len, const std::string &content_type)
	    : BaseRequest(type, path, headers, params), buffer_in(buffer_in), buffer_in_len(buffer_in_len),
	      content_type(content_type) {
		request_body_length = buffer_in_len;
	}
	DUCKDB_API BodyRequestInfo(RequestType type, const std::string &path, const HTTPHeaders &headers, HTTPParams &params,
	                           std::span<const HTTPBodyPiece> body, const std::string &content_type);
	DUCKDB_API ~BodyRequestInfo();

	const_data_ptr_t buffer_in;
	idx_t buffer_in_len;
	std::span<const HTTPBodyPiece> pieces;
	const std::string &content_type;
};

struct PutRequestInfo : public BodyRequestInfo {
	PutRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params,
	               std::span<const HTTPBodyPiece> body, const std::string &content_type)
	    : BodyRequestInfo(RequestType::PUT_REQUEST, path, headers, params, body, content_type) {
	}
	DUCKDB_API ~PutRequestInfo();
};

struct PatchRequestInfo : public BodyRequestInfo {
	PatchRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params,
	                 std::span<const HTTPBodyPiece> body, const std::string &content_type)
	    : BodyRequestInfo(RequestType::PATCH_REQUEST, path, headers, params, body, content_type) {
	}
	DUCKDB_API ~PatchRequestInfo();
};

struct HeadRequestInfo : public BaseRequest {
	HeadRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::HEAD_REQUEST, path, headers, params) {
	}
	DUCKDB_API ~HeadRequestInfo();
};

struct DeleteRequestInfo : public BaseRequest {
	DeleteRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::DELETE_REQUEST, path, headers, params) {
	}
	DUCKDB_API ~DeleteRequestInfo();
};

struct OptionsRequestInfo : public BaseRequest {
	OptionsRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::OPTIONS_REQUEST, path, headers, params) {
	}
};

struct PostRequestInfo : public BaseRequest {
	PostRequestInfo(const std::string &path, const HTTPHeaders &headers, HTTPParams &params, const_data_ptr_t buffer_in,
	                idx_t buffer_in_len)
	    : BaseRequest(RequestType::POST_REQUEST, path, headers, params), buffer_in(buffer_in),
	      buffer_in_len(buffer_in_len) {
		request_body_length = buffer_in_len;
	}

	DUCKDB_API ~PostRequestInfo();

	const_data_ptr_t buffer_in;
	idx_t buffer_in_len;
	std::string buffer_out;
	//! Used to send a GET request with a body (non-standard but supported by some servers)
	bool send_post_as_get_request = false;
};

class HTTPClient {
public:
	HTTPClient() = default;
	explicit HTTPClient(const std::string &proto_host_port) : base_url(proto_host_port) {
	}
	virtual ~HTTPClient() = default;
	//! Apply all request-local settings before use, including clearing absent credentials.
	virtual void Initialize(HTTPParams &http_params) = 0;
	//! Additional provider-specific compatibility check for managed reuse; defaults to false.
	//! Must account for connection-affecting state not represented by HTTPTransportConfig.
	DUCKDB_API virtual bool CanReuse(const HTTPParams &http_params) const;

	virtual std::unique_ptr<HTTPResponse> Get(GetRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Put(PutRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Post(PostRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Options(OptionsRequestInfo &info) = 0;
	virtual std::unique_ptr<HTTPResponse> Patch(PatchRequestInfo &info) = 0;
	//! Remove request-local credentials, headers, callbacks and borrowed state before pooling.
	//! Throw if cleanup cannot make the client reusable; the manager will destroy it.
	virtual void Cleanup() {};

	std::unique_ptr<HTTPResponse> Request(BaseRequest &request);

	const std::string &GetBaseUrl() const {
		return base_url;
	}

	//! The pool's count of reservations when it last gave the client out: of its idle clients the pool reuses the
	//! one whose request started last. A slow connection has been busy with one request while the fast ones came
	//! back and went out again, so the first request after a burst does not get the connection that ended it
	uint64_t reuse_order = 0;

private:
	//! The base URL (scheme + host + port) this client was created for
	const std::string base_url;
};

enum class HTTPTransportReusePolicy : uint8_t {
	//! Requests do not use an HTTPClient and do not consume manager capacity.
	CLIENT_FREE,
	//! Each request uses a bounded client that is destroyed after the request.
	EPHEMERAL,
	//! Compatible clients may be reused only by their creating session.
	SESSION_LOCAL,
	//! Compatible clients may be reused across sessions in one DatabaseInstance.
	SHARED
};

class HTTPUtil {
public:
	HTTPUtil();
	virtual ~HTTPUtil() = default;
	// disable copy constructors
	HTTPUtil(const HTTPUtil &other) = delete;
	HTTPUtil &operator=(const HTTPUtil &) = delete;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	static HTTPUtil &Get(DatabaseInstance &db);

	virtual std::string GetName() const;
	//! Defaults to EPHEMERAL. Reuse requires the CanReuse, Initialize and Cleanup contracts.
	DUCKDB_API virtual HTTPTransportReusePolicy GetTransportReusePolicy() const;

	virtual std::unique_ptr<HTTPParams> InitializeParameters(DatabaseInstance &db, const std::string &path);
	virtual std::unique_ptr<HTTPParams> InitializeParameters(ClientContext &context, const std::string &path);
	virtual std::unique_ptr<HTTPParams> InitializeParameters(optional_ptr<FileOpener> opener,
	                                                    optional_ptr<FileOpenerInfo> info);

	virtual std::unique_ptr<HTTPClient> InitializeClient(HTTPParams &http_params, const std::string &proto_host_port);
	DUCKDB_API virtual std::unique_ptr<HTTPClient> InitializeClientExtended(HTTPParams &http_params,
	                                                                   const std::string &proto_host_port,
	                                                                   const HTTPClientInitializationOptions &options);

	//! Close a client — implementations may cache it for reuse
	virtual void CloseClient(std::unique_ptr<HTTPClient> &&client);

	//! Perform a checked request that throws when the provider returns no response.
	std::unique_ptr<HTTPResponse> Request(BaseRequest &request);
	std::unique_ptr<HTTPResponse> Request(BaseRequest &request, std::unique_ptr<HTTPClient> &client);

	//! Advanced provider hook used by the checked Request wrappers.
	virtual std::unique_ptr<HTTPResponse> SendRequest(BaseRequest &request, std::unique_ptr<HTTPClient> &client);
	virtual void LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response);

	//! Whether a failed request should be retried, possibly using HTTPResponse information, and allowing overrides
	DUCKDB_API virtual bool ShouldRetry(const BaseRequest &request, const HTTPResponse &response);

	//! Whether replaying this request is safe. POST is the only method we cannot assume is idempotent.
	DUCKDB_API static bool IsIdempotent(RequestType type);

	static void ParseHTTPProxyHost(std::string &proxy_value, std::string &hostname_out, idx_t &port_out, idx_t default_port = 80);
	static void DecomposeURL(const std::string &url, std::string &path_out, std::string &proto_host_port_out);
	static HTTPStatusCode ToStatusCode(int32_t status_code);
	static std::string GetStatusMessage(HTTPStatusCode status);
	static std::string CreateSignatureV4(EncryptionUtil &encryption_util, const SignatureV4Params &sig_params);

private:
	std::unique_ptr<HTTPClient> InitializeClientWithPolicy(BaseRequest &request, HTTPClientCachePolicy cache_policy);
	std::unique_ptr<HTTPResponse> SendRequestOnce(BaseRequest &request, HTTPClient &client,
	                                         HTTPClientCachePolicy initial_cache_policy,
	                                         HTTPClientCachePolicy &retry_cache_policy);

public:
	static std::unique_ptr<HTTPResponse>
	RunRequestWithRetry(const std::function<std::unique_ptr<HTTPResponse>(void)> &on_request, const BaseRequest &request,
	                    const std::function<void(void)> &retry_cb);
};
} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t customize::enum_name<duckdb::RequestType>(duckdb::RequestType value) noexcept {
	switch (value) {
	case duckdb::RequestType::GET_REQUEST:
		return "GET";
	case duckdb::RequestType::PUT_REQUEST:
		return "PUT";
	case duckdb::RequestType::HEAD_REQUEST:
		return "HEAD";
	case duckdb::RequestType::DELETE_REQUEST:
		return "DELETE";
	case duckdb::RequestType::POST_REQUEST:
		return "POST";
	case duckdb::RequestType::OPTIONS_REQUEST:
		return "OPTIONS";
	case duckdb::RequestType::PATCH_REQUEST:
		return "PATCH";
	}
	return default_tag;
}

} // namespace magic_enum
