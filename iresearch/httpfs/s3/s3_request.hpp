#pragma once

#include "iresearch/httpfs/http/httpfs.hpp"
#include "iresearch/httpfs/s3/s3_url.hpp"

#include "iresearch/common/encryption_state.hpp"

#include <functional>
#include <initializer_list>

namespace duckdb {

class ClientContext;
class HTTPRetryBudget;
class S3FileHandle;

struct S3RefreshableHTTPParams {
public:
	S3RefreshableHTTPParams() = default;
	explicit S3RefreshableHTTPParams(const HTTPFSParams &params);

public:
	void Apply(HTTPFSParams &target) const;
	bool operator==(const S3RefreshableHTTPParams &other) const;

public:
	std::string http_proxy;
	idx_t http_proxy_port = 0;
	std::string http_proxy_username;
	std::string http_proxy_password;
	irs::containers::NodeHashMap<std::string, std::string> extra_headers;
	bool override_verify_ssl = false;
	bool verify_ssl = true;
	std::string bearer_token;
};

enum class S3RequestTarget : uint8_t { OBJECT, BUCKET };
enum class S3RequestOperation : uint8_t {
	HEAD_OBJECT,
	GET_OBJECT,
	PUT_OBJECT,
	DELETE_OBJECT,
	LIST_OBJECTS,
	DELETE_OBJECTS,
	CREATE_MULTIPART_UPLOAD,
	UPLOAD_PART,
	COMPLETE_MULTIPART_UPLOAD,
	ABORT_MULTIPART_UPLOAD,
	COPY_OBJECT
};
enum class S3ReceivedResponseAction : uint8_t { ACCEPT, RETRY_FRESH_CONNECTION };

struct S3RequestOperationInfo {
	RequestType request_type;
	S3RequestTarget target;
	const char *description;
	bool retry_timeout;
	bool retry_received_response;
	bool uses_kms_headers;
	bool uses_sse_customer_headers;
};

struct S3RequestQuery {
	S3RequestQuery() = default;
	S3RequestQuery(std::initializer_list<std::pair<std::string, std::string>> parameters);
	explicit S3RequestQuery(std::vector<std::pair<std::string, std::string>> parameters);

public:
	const std::string &WireQuery() const;
	const std::string &CanonicalQuery() const;

private:
	std::vector<std::pair<std::string, std::string>> parameters;
	std::string wire_query;
	std::string canonical_query;
};

struct S3RequestSnapshot : public HTTPRequestSnapshot {
public:
	S3RequestSnapshot(const HTTPFSParams &http_params, const S3AuthParams &auth_params_p, std::string refresh_path_p,
	                  std::weak_ptr<ClientContext> client_context_p = {}, bool credential_refresh_enabled_p = true,
	                  bool region_redirected_p = false, idx_t credential_generation_p = 0,
	                  std::optional<S3MultipartUploadPolicy> multipart_upload_policy_p = {});
	S3RequestSnapshot(const HTTPFSParams &http_params, const S3RequestSnapshot &other);

public:
	static constexpr HTTPRequestSnapshotType TYPE = HTTPRequestSnapshotType::S3;
	S3AuthParams auth_params;
	std::string refresh_path;
	std::weak_ptr<ClientContext> client_context;
	//! Reloads the secret of a handle opened outside a client context
	std::weak_ptr<DatabaseInstance> database;
	bool credential_refresh_enabled;
	bool region_redirected;
	idx_t credential_generation;
	std::optional<S3MultipartUploadPolicy> multipart_upload_policy;
};

struct S3RequestContext {
	S3RequestOperation operation;
	CapturedHTTPRequestSnapshot captured;
	std::string display_url;
	//! Retries admitted for HTTP 429 or 503 responses.
	idx_t throttled_retries = 0;

	const S3AuthParams &GetAuthParams() const {
		D_ASSERT(captured.snapshot);
		return captured.snapshot->Cast<S3RequestSnapshot>().auth_params;
	}
};

struct S3RequestResult {
	std::unique_ptr<HTTPResponse> response;
	S3RequestContext context;
};

struct S3RequestSpec {
	using CreateQueryCallback = std::function<S3RequestQuery(const ParsedS3Url &)>;

	std::string url;
	S3RequestOperation operation;
	CreateQueryCallback create_query;
	std::string payload_hash;
	std::string content_type;
	std::string content_md5;
	HTTPObjectVersion object_version;
	HTTPReadCondition read_condition;
	//! Headers added to the request before it is signed
	HTTPHeaders extra_headers;
};

struct S3RequestData {
	friend struct S3RequestExecutor;

private:
	S3RequestData(S3RequestOperation operation_p, S3AuthParams auth_params_p, HTTPRetryBudget &retry_budget_p)
	    : operation(operation_p), auth_params(std::move(auth_params_p)), retry_budget(retry_budget_p) {
	}
	S3RequestData(S3RequestData &&) = default;

public:
	S3RequestOperation operation;
	S3AuthParams auth_params;
	std::unique_ptr<HTTPParams> http_params;
	CapturedHTTPRequestSnapshot captured;
	std::string http_url;
	std::string display_url;
	HTTPHeaders headers;

private:
	//! Borrowed from the executor for this operation, including all reconstructed requests.
	HTTPRetryBudget &retry_budget;
};

struct S3RequestUtil {
	static const S3RequestOperationInfo &GetOperationInfo(S3RequestOperation operation);
	static HTTPHeaders CreateHeaders(EncryptionUtil &encryption_util, const ParsedS3Url &parsed_url,
	                                 S3RequestOperation operation, const S3RequestQuery &query,
	                                 const S3AuthParams &auth_params, std::string date_now = "", std::string datetime_now = "",
	                                 std::string payload_hash = "", std::string content_type = "", std::string content_md5 = "",
	                                 const HTTPConfiguredHeaders &configured_headers = {},
	                                 const HTTPReadCondition &read_condition = {},
	                                 const HTTPHeaders &extra_headers = {});
	static std::string GetPayloadHash(EncryptionUtil &encryption_util, const_data_ptr_t buffer, idx_t buffer_len);
	static bool IsRequestTimeout(const HTTPResponse &response);
	static bool IsRetryableReceivedResponse(const HTTPResponse &response);
	//! Whether a raised request error carries a throttling status, matching core's throttled retry admission.
	static bool IsThrottledError(const ErrorData &error);

	static std::string ParseError(const std::string &error);
	static HTTPException GetError(const S3AuthParams &auth_params, const HTTPResponse &response,
	                              RequestType request_type, std::string_view operation, std::string_view display_url);
	static HTTPException GetRequestError(const S3RequestContext &request_context, const HTTPResponse &response);
	static HTTPException GetRequestError(const S3RequestData &request_data, const HTTPResponse &response);
};

struct S3RequestExecutor {
	//! Callbacks run synchronously and must not retain request data.
	using RequestCallback = std::function<std::unique_ptr<HTTPResponse>(S3RequestData &)>;
	using RegionRedirectCallback = std::function<void(const S3RequestData &, const std::string &, const std::string &)>;
	using ReceivedResponseCallback =
	    std::function<S3ReceivedResponseAction(const S3RequestData &, const HTTPResponse &)>;

	static S3RequestResult RunSession(EncryptionUtil &encryption_util, HTTPRequestSession &session,
	                                  const S3RequestSpec &spec, const RequestCallback &request,
	                                  const RegionRedirectCallback &region_redirect = {},
	                                  const ReceivedResponseCallback &response_callback = {});
	static S3RequestResult RunHandle(EncryptionUtil &encryption_util, S3FileHandle &handle, const S3RequestSpec &spec,
	                                 const RequestCallback &request);

	static bool SetSessionRegion(HTTPRequestSession &session, const std::string &correct_region, std::string &previous_region);
	static bool CredentialRefreshEnabled(optional_ptr<FileOpener> opener);
	static S3RefreshableHTTPParams ReadRefreshableHTTPParams(HTTPFSUtil &http_util, optional_ptr<FileOpener> opener,
	                                                         const std::string &path);
	static std::shared_ptr<HTTPRequestSession> CreateSession(optional_ptr<FileOpener> opener, const std::string &path,
	                                                    const S3AuthParams &auth_params);
	static std::unique_ptr<HTTPResponse> SendSessionRequest(HTTPRequestSession &session, S3RequestData &request_data,
	                                                   BaseRequest &request);
	static std::unique_ptr<HTTPResponse> SendHandleRequest(S3FileHandle &handle, S3RequestData &request_data,
	                                                  BaseRequest &request);

private:
	using FreshConnectionCallback = std::function<void(const S3RequestData &)>;
	using RefreshCallback = std::function<bool(const S3RequestData &)>;
	using SetRegionCallback = std::function<void(const S3RequestData &, const std::string &)>;

	static S3RequestResult Run(EncryptionUtil &encryption_util, HTTPRequestSession &session, const S3RequestSpec &spec,
	                           const RequestCallback &request, const RefreshCallback &refresh_auth_params,
	                           const SetRegionCallback &set_region, const FreshConnectionCallback &fresh_connection,
	                           const ReceivedResponseCallback &response_callback = {});
	static bool TryRefreshSession(HTTPRequestSession &session, const S3RequestData &request_data);
	static void InvalidateSessionConnections(HTTPRequestSession &session);
	static S3RequestData CreateRequestData(EncryptionUtil &encryption_util, const CapturedHTTPRequestSnapshot &captured,
	                                       const S3RequestSpec &spec, HTTPRetryBudget &retry_budget);
};

} // namespace duckdb
