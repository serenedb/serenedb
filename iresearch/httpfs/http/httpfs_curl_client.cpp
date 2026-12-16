#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/httpfs/http/http_state.hpp"
#include <absl/base/thread_annotations.h>
#include "iresearch/logging/logger.hpp"

#define CPPHTTPLIB_OPENSSL_SUPPORT

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <curl/curl.h>
#include <sys/stat.h>
#include "iresearch/common/exception/http_exception.hpp"

#ifndef EMSCRIPTEN
#include "iresearch/httpfs/http/httpfs_curl_client.hpp"
#endif

namespace duckdb {

// we statically compile in libcurl, which means the cert file location of the build machine is the
// place curl will look. But not every distro has this file in the same location, so we search a
// number of common locations and use the first one we find.
static constexpr const char *CERT_FILE_LOCATIONS[] = {
    // Arch, Debian-based, Gentoo
    "/etc/ssl/certs/ca-certificates.crt",
    // RedHat 7 based
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    // Redhat 6 based
    "/etc/pki/tls/certs/ca-bundle.crt",
    // OpenSUSE
    "/etc/ssl/ca-bundle.pem",
    // Alpine
    "/etc/ssl/cert.pem"};

//! Grab the first path that exists, from a list of well-known locations
std::string SelectCURLCertPath() {
	for (const auto &ca_file : CERT_FILE_LOCATIONS) {
		struct stat buf;
		if (stat(ca_file, &buf) == 0) {
			return ca_file;
		}
	}
	return {};
}

static size_t ReadBody(char *buffer, size_t size, size_t nitems, void *userp) {
	return static_cast<HTTPBodyReader *>(userp)->Read(data_ptr_cast(buffer), size * nitems);
}

static int SeekBody(void *userp, curl_off_t offset, int origin) {
	if (origin != SEEK_SET || offset < 0) {
		return CURL_SEEKFUNC_CANTSEEK;
	}
	return static_cast<HTTPBodyReader *>(userp)->Seek(NumericCast<idx_t>(offset)) ? CURL_SEEKFUNC_OK
	                                                                              : CURL_SEEKFUNC_FAIL;
}

static size_t RequestHeaderCallback(char *contents, size_t size, size_t nmemb, void *userp) {
	auto total_size = size * nmemb;
	std::string_view header(char_ptr_cast(contents), total_size);
	auto &header_collection = *static_cast<std::vector<HTTPHeaders> *>(userp);

	// Trim trailing \r\n
	if (header.ends_with('\n')) {
		header.remove_suffix(1);
		if (header.ends_with('\r')) {
			header.remove_suffix(1);
		}
	}

	// If header starts with HTTP/... curl has followed a redirect and we have a new Header,
	// so we push back a new header_collection and store headers from the redirect there.
	if (header.starts_with("HTTP/")) {
		header_collection.emplace_back();
		header_collection.back().Insert("__RESPONSE_STATUS__", std::string(header));
	}

	idx_t colon_pos = header.find(':');

	if (colon_pos != std::string::npos) {
		if (header_collection.empty()) {
			header_collection.emplace_back();
		}
		auto value = header.substr(colon_pos + 1);
		if (value.starts_with(' ')) {
			value.remove_prefix(1);
		}
		header_collection.back().Append(std::string(header.substr(0, colon_pos)), std::string(value));
	}
	// TODO: log headers that don't follow the header format

	return total_size;
}

// How long a shared DNS entry may be reused. Object stores such as S3 answer with a rotating set of
// front-end addresses, and every client and every retry reuses whichever address the shared cache holds.
// Curl's default of 60 seconds keeps a stalled request on the same address for the whole minute, while a
// burst of parallel requests still resolves a host only once at this bound.
static constexpr long SHARED_DNS_CACHE_TIMEOUT_SECONDS = 5;

static absl::Mutex &GetCurlShareLock(curl_lock_data data) {
	static absl::Mutex share_locks[CURL_LOCK_DATA_LAST];
	return share_locks[data];
}

// curl acquires and releases share locks in separate callbacks.
static void CurlShareLock(CURL *, curl_lock_data data, curl_lock_access, void *) ABSL_NO_THREAD_SAFETY_ANALYSIS {
	GetCurlShareLock(data).lock();
}

static void CurlShareUnlock(CURL *, curl_lock_data data, void *) ABSL_NO_THREAD_SAFETY_ANALYSIS {
	GetCurlShareLock(data).unlock();
}

// Share DNS entries across curl clients.
static CURLSH *GetCurlDNSShare() {
	static CURLSH *share = [] {
		auto sh = curl_share_init();
		if (!sh) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY), ERR_MSG("Failed to initialize curl DNS sharing"),
			                ERR_HINT(OUT_OF_MEMORY_HINT));
		}
		auto check_result = [sh](CURLSHcode result) {
			if (result != CURLSHE_OK) {
				curl_share_setopt(sh, CURLSHOPT_LOCKFUNC, nullptr);
				curl_share_setopt(sh, CURLSHOPT_UNLOCKFUNC, nullptr);
				curl_share_cleanup(sh);
				throw IOException("Failed to configure curl DNS sharing (%s)", curl_share_strerror(result));
			}
		};
		check_result(curl_share_setopt(sh, CURLSHOPT_SHARE, CURL_LOCK_DATA_DNS));
		check_result(curl_share_setopt(sh, CURLSHOPT_LOCKFUNC, CurlShareLock));
		check_result(curl_share_setopt(sh, CURLSHOPT_UNLOCKFUNC, CurlShareUnlock));
		return sh;
	}();
	return share;
}

CURLHandle::CURLHandle() {
	curl = curl_easy_init();
	if (!curl) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to initialize curl"));
	}
	// Avoid changing signal handlers during concurrent requests.
	SetOption(CURLOPT_NOSIGNAL, 1L);
}

CURLHandle::CURLHandle(bool use_native_ca) : CURLHandle() {
	SetOption(CURLOPT_SHARE, GetCurlDNSShare());
	SetOption(CURLOPT_DNS_CACHE_TIMEOUT, SHARED_DNS_CACHE_TIMEOUT_SECONDS);
	SetOption(CURLOPT_MAXCONNECTS, 1L);
	long ssl_options = CURLSSLOPT_AUTO_CLIENT_CERT;
	if (use_native_ca) {
		ssl_options |= CURLSSLOPT_NATIVE_CA;
	}
	SetOption(CURLOPT_SSL_OPTIONS, ssl_options);
	SetOption(CURLOPT_PATH_AS_IS, 1L);
}

CURLHandle::~CURLHandle() {
	curl_easy_cleanup(curl);
}

uint16_t CURLHandle::GetResponseCode() {
	long response_code = 0; // NOLINT(google-runtime-int): required by curl_easy_getinfo
	auto result = curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response_code);
	if (result != CURLE_OK) {
		throw IOException("Failed to read curl response status: %s", curl_easy_strerror(result));
	}
	return NumericCast<uint16_t>(response_code);
}

CURLURLHandle::CURLURLHandle(CURLU *handle_p) : handle(handle_p) {
	if (!handle) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to initialize CURL URL"));
	}
}

CURLURLHandle::CURLURLHandle(const CURLURLHandle &other) : CURLURLHandle(curl_url_dup(other.handle)) {
}

CURLURLHandle::~CURLURLHandle() {
	curl_url_cleanup(handle);
}

struct RequestInfo {
	std::string url = "";
	std::string body = "";
	uint16_t response_code = 0;
	std::vector<HTTPHeaders> header_collection;
};

struct CURLGlobalState {
	absl::Mutex lock;
	idx_t client_count ABSL_GUARDED_BY(lock) = 0;
};

static CURLGlobalState &GetCURLGlobalState() {
	static CURLGlobalState state;
	return state;
}

class HTTPFSCurlClient : public HTTPClient {
private:
	struct ClientConfigurator {
		static void Configure(HTTPFSCurlClient &client, HTTPFSParams &params) {
			client.state = params.state;
			InitializeHandle(client, params);
			client.request_info = std::make_unique<RequestInfo>();
			ConfigureCredentials(client, params);
			ConfigureConnection(client, params);
			ConfigureTimeoutsAndCallbacks(client, params);
			ConfigureProxy(client, params);
		}

	private:
		static void InitializeHandle(HTTPFSCurlClient &client, const HTTPFSParams &params) {
			const auto reuse_domain = params.GetTransportReuseDomain();
			if (client.curl && client.transport_reuse_domain.IsValid() &&
			    client.transport_reuse_domain.GetIndex() == reuse_domain) {
				return;
			}
			HTTPFSCurlClient::InitCurlGlobal();
			client.curl = std::make_unique<CURLHandle>(params.ca_cert_file.empty());
			client.transport_reuse_domain = reuse_domain;
			client.resolved_cert_file_path = params.ca_cert_file.empty() ? SelectCURLCertPath() : params.ca_cert_file;
		}

		static void ConfigureCredentials(HTTPFSCurlClient &client, const HTTPFSParams &params) {
			if (params.bearer_token.empty()) {
				client.curl->SetOption(CURLOPT_XOAUTH2_BEARER, nullptr);
				client.curl->SetOption(CURLOPT_HTTPAUTH, CURLAUTH_NONE);
			} else {
				client.curl->SetOption(CURLOPT_XOAUTH2_BEARER, params.bearer_token.c_str());
				client.curl->SetOption(CURLOPT_HTTPAUTH, CURLAUTH_BEARER);
			}
			client.curl->SetOption(CURLOPT_CAINFO, client.resolved_cert_file_path.empty()
			                                           ? nullptr
			                                           : client.resolved_cert_file_path.c_str());
		}

		static void ConfigureConnection(HTTPFSCurlClient &client, const HTTPFSParams &params) {
			client.curl->SetOption(CURLOPT_FORBID_REUSE, params.keep_alive ? 0L : 1L);
			const bool verify_ssl = params.VerifyServerCertificate();
			client.curl->SetOption(CURLOPT_SSL_VERIFYPEER, verify_ssl ? 1L : 0L);
			client.curl->SetOption(CURLOPT_SSL_VERIFYHOST, verify_ssl ? 2L : 0L);
		}

		static void ConfigureTimeoutsAndCallbacks(HTTPFSCurlClient &client, const HTTPFSParams &params) {
			client.curl->SetOption(CURLOPT_CONNECTTIMEOUT_MS, NumericCast<long>(MinValue<uint64_t>(
			                                                      params.connect_timeout_ms, params.timeout * 1000)));
			client.curl->SetOption(CURLOPT_TIMEOUT, 0L);
			client.curl->SetOption(CURLOPT_LOW_SPEED_LIMIT, 1024L);
			client.curl->SetOption(CURLOPT_LOW_SPEED_TIME, params.timeout);
			client.curl->SetOption(CURLOPT_ACCEPT_ENCODING, nullptr);
			client.curl->SetOption(CURLOPT_FOLLOWLOCATION, params.follow_location ? 1L : 0L);
			client.curl->SetOption(CURLOPT_SUPPRESS_CONNECT_HEADERS, 1L);
			client.curl->SetOption(CURLOPT_HEADERFUNCTION, RequestHeaderCallback);
			client.curl->SetOption(CURLOPT_HEADERDATA, &client.request_info->header_collection);
			client.curl->SetOption(CURLOPT_WRITEFUNCTION, BodyWriteCallback);
			client.curl->SetOption(CURLOPT_WRITEDATA, &client);
		}

		static void ConfigureProxy(HTTPFSCurlClient &client, const HTTPFSParams &params) {
			client.curl->SetOption(CURLOPT_PROXY, nullptr);
			client.curl->SetOption(CURLOPT_PROXYUSERNAME, nullptr);
			client.curl->SetOption(CURLOPT_PROXYPASSWORD, nullptr);
			if (params.http_proxy.empty()) {
				return;
			}
			client.curl->SetOption(CURLOPT_PROXY, absl::StrCat(params.http_proxy, ":", params.http_proxy_port).c_str());
			if (!params.http_proxy_username.empty()) {
				client.curl->SetOption(CURLOPT_PROXYUSERNAME, params.http_proxy_username.c_str());
				client.curl->SetOption(CURLOPT_PROXYPASSWORD, params.http_proxy_password.c_str());
			}
		}
	};

	class GetTransferState {
	public:
		GetTransferState(HTTPFSCurlClient &client_p, GetRequestInfo &request_p)
		    : client(client_p), request(request_p), stream_content(bool(request.content_handler)) {
			try {
				client.curl->SetOption(CURLOPT_HEADERFUNCTION, HeaderCallback);
				client.curl->SetOption(CURLOPT_HEADERDATA, this);
				client.curl->SetOption(CURLOPT_WRITEFUNCTION, WriteCallback);
				client.curl->SetOption(CURLOPT_WRITEDATA, this);
			} catch (...) {
				// Discard a handle that may retain callbacks to this incomplete transfer.
				client.curl.reset();
				throw;
			}
		}

		~GetTransferState() {
			try {
				client.curl->SetOption(CURLOPT_HEADERFUNCTION, RequestHeaderCallback);
				client.curl->SetOption(CURLOPT_HEADERDATA, &client.request_info->header_collection);
				client.curl->SetOption(CURLOPT_WRITEFUNCTION, BodyWriteCallback);
				client.curl->SetOption(CURLOPT_WRITEDATA, &client);
			} catch (...) {
				// Cleanup must not throw or leave callbacks pointing to this destroyed transfer.
				client.curl.reset();
			}
		}

	public:
		std::unique_ptr<HTTPResponse> Finish(CURLcode result) {
			client.request_info->response_code = client.curl->GetResponseCode();
			const bool include_body = !stream_content || client.request_info->response_code >= 400;
			std::unique_ptr<HTTPResponse> response;
			try {
				if (error) {
					std::rethrow_exception(error);
				}
				if (stopped) {
					result = CURLE_OK;
				}

				if (result == CURLE_OK && !response_handler_called) {
					response_handler_called = true;
					response = client.TransformResponseCurl(result, include_body);
					if (request.response_handler) {
						request.response_handler(*response);
					}
				}
			} catch (...) {
				RecordMetrics();
				throw;
			}
			RecordMetrics();
			if (!response) {
				response = client.TransformResponseCurl(result, include_body);
			}
			return response;
		}

	private:
		static size_t HeaderCallback(char *contents, size_t size, size_t nmemb, void *userp) {
			auto &state = *static_cast<GetTransferState *>(userp);
			const auto total_size = RequestHeaderCallback(
			    contents, size, nmemb, static_cast<void *>(&state.client.request_info->header_collection));
			if (total_size == 0 || !state.IsEndOfHeaders(contents, total_size)) {
				return total_size;
			}
			try {
				if (!state.response_started && !state.StartResponse()) {
					return state.stopped ? 0 : total_size;
				}
			} catch (...) {
				state.error = std::current_exception();
				return 0;
			}
			return total_size;
		}

		static size_t WriteCallback(char *contents, size_t size, size_t nmemb, void *userp) {
			auto &state = *static_cast<GetTransferState *>(userp);
			const auto total_size = size * nmemb;
			try {
				return state.Write(contents, total_size);
			} catch (...) {
				state.error = std::current_exception();
				return 0;
			}
		}

		static bool IsEndOfHeaders(void *contents, idx_t size) {
			auto header = const_char_ptr_cast(contents);
			return (size == 2 && header[0] == '\r' && header[1] == '\n') || (size == 1 && header[0] == '\n');
		}

		size_t Write(void *contents, idx_t size) {
			if (!response_started && !StartResponse()) {
				return stopped ? 0 : size;
			}
			if (!stream_content || client.request_info->response_code >= 400) {
				client.AppendBody(char_ptr_cast(contents), size);
			} else if (!request.content_handler(const_data_ptr_cast(contents), size)) {
				stopped = true;
				return 0;
			}
			bytes_received += size;
			return size;
		}

		bool StartResponse() {
			auto response_code = client.curl->GetResponseCode();
			client.request_info->response_code = response_code;
			if (response_code < 200 || (response_code >= 300 && response_code < 400)) {
				return false;
			}
			response_started = true;
			if (!stream_content || response_code >= 400) {
				return true;
			}
			response_handler_called = true;
			if (request.response_handler) {
				auto response = client.TransformResponseCurl(CURLE_OK, false);
				if (!request.response_handler(*response)) {
					stopped = true;
					return false;
				}
			}
			return true;
		}

		void RecordMetrics() {
			request.bytes_received = bytes_received;
			double starttransfer_seconds = 0;
			if (curl_easy_getinfo(*client.curl, CURLINFO_STARTTRANSFER_TIME, &starttransfer_seconds) == CURLE_OK &&
			    starttransfer_seconds > 0) {
				request.have_time_to_fst_byte = true;
				request.time_to_fst_byte_sec = starttransfer_seconds;
			}

			if (client.state) {
				client.state->RecordBytesReceived(bytes_received);
			}
		}

	private:
		HTTPFSCurlClient &client;
		GetRequestInfo &request;
		const bool stream_content;
		std::exception_ptr error;
		idx_t bytes_received = 0;
		bool response_started = false;
		bool response_handler_called = false;
		bool stopped = false;
	};

public:
	HTTPFSCurlClient(HTTPFSParams &http_params, const std::string &proto_host_port)
	    : HTTPClient(proto_host_port), curl_base_url(NewBaseUrl()) {
		auto result = curl_url_set(curl_base_url.Get(), CURLUPART_URL, proto_host_port.c_str(), 0);
		if (result != CURLUE_OK) {
			throw IOException("Failed to initialize curl URL: %s", curl_url_strerror(result));
		}
		Initialize(http_params);
	}
	~HTTPFSCurlClient() override {
		DestroyCurlGlobal();
	}

public:
	void Initialize(HTTPParams &http_p) override {
		auto &http_params = http_p.Cast<HTTPFSParams>();
		http_params.PrepareTransportReuseDomain();
		if (CanReuse(http_params) &&
		    http_params.http_util.GetTransportReusePolicy() == HTTPTransportReusePolicy::SHARED && http_params.logger &&
		    http_params.logger->ShouldLog(HTTPFSInfoLogType::NAME, HTTPFSInfoLogType::LEVEL)) {
			http_params.logger->WriteLog(HTTPFSInfoLogType::NAME, HTTPFSInfoLogType::LEVEL,
			                             HTTPFSInfoLogType::ConstructLogMessage("connection_cache_hit", GetBaseUrl()));
		}
		ClientConfigurator::Configure(*this, http_params);
	}

	bool CanReuse(const HTTPParams &http_p) const override {
		auto &http_params = http_p.Cast<HTTPFSParams>();
		return curl && http_params.CanReuseTransport() && transport_reuse_domain.IsValid() &&
		       transport_reuse_domain.GetIndex() == http_params.GetTransportReuseDomain();
	}
	static void AddUserAgentIfAvailable(HTTPFSParams &http_params, HTTPHeaders &header_map) {
		if (!http_params.user_agent.empty()) {
			header_map.Insert("User-Agent", http_params.user_agent);
		}
	}

	std::unique_ptr<HTTPResponse> Get(GetRequestInfo &info) override {
		AddUserAgentIfAvailable(info.params.Cast<HTTPFSParams>(), info.headers);
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(RequestType::GET_REQUEST);
		}

		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		request_info->url = info.url;

		CURLcode res;
		{
			curl->SetOption(CURLOPT_NOBODY, 0L);
			curl->SetOption(CURLOPT_HTTPGET, 1L);
			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());
			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());
			curl->SetOption(
			    CURLOPT_TIMEOUT_MS,
			    info.expected_bytes == 0 ? 0L : NumericCast<long>(info.params.BodyDeadlineMs(info.expected_bytes)));
			GetTransferState transfer(*this, info);
			res = curl->Execute();
			curl->SetOption(CURLOPT_TIMEOUT_MS, 0L);
			return transfer.Finish(res);
		}
	}

	std::unique_ptr<HTTPResponse> Put(PutRequestInfo &info) override {
		return SendBody(info, "PUT");
	}

	std::unique_ptr<HTTPResponse> Patch(PatchRequestInfo &info) override {
		return SendBody(info, "PATCH");
	}

	std::unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) override {
		AddUserAgentIfAvailable(info.params.Cast<HTTPFSParams>(), info.headers);
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(RequestType::HEAD_REQUEST);
		}

		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		request_info->url = info.url;
		// transform parameters

		CURLcode res;
		{
			// Perform HEAD request instead of GET
			curl->SetOption(CURLOPT_NOBODY, 1L);
			curl->SetOption(CURLOPT_HTTPGET, 0L);

			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());

			// Add headers if any
			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());

			// Execute HEAD request
			res = curl->Execute();
			curl->SetOption(CURLOPT_NOBODY, 0L);
			curl->SetOption(CURLOPT_HTTPGET, 1L);
		}

		request_info->response_code = curl->GetResponseCode();
		return TransformBufferedResponseCurl(res);
	}

	std::unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &info) override {
		AddUserAgentIfAvailable(info.params.Cast<HTTPFSParams>(), info.headers);
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(RequestType::DELETE_REQUEST);
		}
		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		// transform parameters
		request_info->url = info.url;

		CURLcode res;
		{
			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());

			// Set DELETE request method
			curl->SetOption(CURLOPT_CUSTOMREQUEST, "DELETE");

			// Add headers if any
			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());

			// Execute DELETE request
			res = curl->Execute();
			curl->SetOption(CURLOPT_CUSTOMREQUEST, nullptr);
		}

		// Get HTTP response status code
		request_info->response_code = curl->GetResponseCode();
		return TransformBufferedResponseCurl(res);
	}

	std::unique_ptr<HTTPResponse> Options(OptionsRequestInfo &info) override {
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(RequestType::OPTIONS_REQUEST);
		}
		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		request_info->url = info.url;

		CURLcode res;
		{
			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());

			curl->SetOption(CURLOPT_CUSTOMREQUEST, "OPTIONS");

			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());

			res = curl->Execute();
			curl->SetOption(CURLOPT_CUSTOMREQUEST, nullptr);
		}

		request_info->response_code = curl->GetResponseCode();
		return TransformBufferedResponseCurl(res);
	}

	std::unique_ptr<HTTPResponse> Post(PostRequestInfo &info) override {
		AddUserAgentIfAvailable(info.params.Cast<HTTPFSParams>(), info.headers);
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(RequestType::POST_REQUEST);
			state->RecordBytesSent(info.buffer_in_len);
		}

		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		if (!info.headers.HasHeader("Content-Type")) {
			curl_headers.Add("Content-Type: application/octet-stream");
		}
		// transform parameters
		request_info->url = info.url;

		CURLcode res;
		{
			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());
			if (info.send_post_as_get_request) {
				curl->SetOption(CURLOPT_CUSTOMREQUEST, "GET");
			} else {
				curl->SetOption(CURLOPT_POST, 1L);
			}
			// Set POST body
			curl->SetOption(CURLOPT_POSTFIELDS, const_char_ptr_cast(info.buffer_in));
			curl->SetOption(CURLOPT_POSTFIELDSIZE_LARGE, NumericCast<curl_off_t>(info.buffer_in_len));

			// Add headers if any
			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());

			// Execute POST request
			res = curl->Execute();
			curl->SetOption(CURLOPT_CUSTOMREQUEST, nullptr);
			curl->SetOption(CURLOPT_POSTFIELDS, nullptr);
			curl->SetOption(CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(0));
			curl->SetOption(CURLOPT_POST, 0L);
		}

		request_info->response_code = curl->GetResponseCode();
		info.buffer_out = request_info->body;

		return TransformBufferedResponseCurl(res);
	}

	void Cleanup() override {
		state = nullptr;
		try {
			if (curl) {
				curl->SetOption(CURLOPT_CURLU, nullptr);
				curl->SetOption(CURLOPT_URL, nullptr);
				curl->SetOption(CURLOPT_HTTPHEADER, nullptr);
				curl->SetOption(CURLOPT_POSTFIELDS, nullptr);
				curl->SetOption(CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(0));
				curl->SetOption(CURLOPT_CUSTOMREQUEST, nullptr);
				// Clearing POSTFIELDS selects POST, so restore a bodyless default before reuse.
				curl->SetOption(CURLOPT_HTTPGET, 1L);
				curl->SetOption(CURLOPT_HEADERFUNCTION, nullptr);
				curl->SetOption(CURLOPT_HEADERDATA, nullptr);
				curl->SetOption(CURLOPT_WRITEFUNCTION, nullptr);
				curl->SetOption(CURLOPT_WRITEDATA, nullptr);
				curl->SetOption(CURLOPT_XOAUTH2_BEARER, nullptr);
				curl->SetOption(CURLOPT_HTTPAUTH, CURLAUTH_NONE);
				curl->SetOption(CURLOPT_CAINFO, nullptr);
				curl->SetOption(CURLOPT_PROXY, nullptr);
				curl->SetOption(CURLOPT_PROXYUSERNAME, nullptr);
				curl->SetOption(CURLOPT_PROXYPASSWORD, nullptr);
			}
		} catch (...) {
			curl.reset();
			request_info.reset();
			throw;
		}
		request_info.reset();
	}

private:
	std::unique_ptr<HTTPResponse> SendBody(BodyRequestInfo &info, const char *method) {
		AddUserAgentIfAvailable(info.params.Cast<HTTPFSParams>(), info.headers);
		ResetRequestInfo();
		if (state) {
			state->RecordRequest(info.type);
			state->RecordBytesSent(info.buffer_in_len);
		}

		auto curl_headers = TransformHeadersCurl(info.headers, info.params);
		if (!info.headers.HasHeader("Content-Type")) {
			curl_headers.Add(absl::StrCat("Content-Type: ", info.content_type).c_str());
		}
		const bool pieced = !info.pieces.empty();
		// transform parameters
		request_info->url = info.url;

		CURLcode res;
		{
			CURLURLHandle url(curl_base_url);
			SetRequestURL(url, info.url, info.path);

			curl->SetOption(CURLOPT_URL, nullptr);
			curl->SetOption(CURLOPT_CURLU, url.Get());

			curl->SetOption(CURLOPT_CUSTOMREQUEST, method);
			HTTPBodyReader reader(info.pieces);
			if (pieced) {
				curl->SetOption(CURLOPT_POST, 1L);
				curl->SetOption(CURLOPT_POSTFIELDS, nullptr);
				curl->SetOption(CURLOPT_READFUNCTION, ReadBody);
				curl->SetOption(CURLOPT_READDATA, &reader);
				curl->SetOption(CURLOPT_SEEKFUNCTION, SeekBody);
				curl->SetOption(CURLOPT_SEEKDATA, &reader);
			} else {
				curl->SetOption(CURLOPT_POSTFIELDS, const_char_ptr_cast(info.buffer_in));
			}
			curl->SetOption(CURLOPT_POSTFIELDSIZE_LARGE, NumericCast<curl_off_t>(info.buffer_in_len));

			// Apply headers
			curl->SetOption(CURLOPT_HTTPHEADER, curl_headers.Get());

			res = curl->Execute();
			curl->SetOption(CURLOPT_CUSTOMREQUEST, nullptr);
			curl->SetOption(CURLOPT_POSTFIELDS, nullptr);
			curl->SetOption(CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(0));
			if (pieced) {
				curl->SetOption(CURLOPT_POST, 0L);
				curl->SetOption(CURLOPT_READFUNCTION, nullptr);
				curl->SetOption(CURLOPT_READDATA, nullptr);
				curl->SetOption(CURLOPT_SEEKFUNCTION, nullptr);
				curl->SetOption(CURLOPT_SEEKDATA, nullptr);
			}
		}

		request_info->response_code = curl->GetResponseCode();

		return TransformBufferedResponseCurl(res);
	}

	static void SetRequestURL(CURLURLHandle &url, const std::string &request_url, const std::string &request_path) {
		// A leading '//' is a network-path reference to the URL API, so set the complete URL in that case.
		const auto &url_part = absl::StartsWith(request_path, "//") ? request_url : request_path;
		auto result = curl_url_set(url.Get(), CURLUPART_URL, url_part.c_str(), CURLU_PATH_AS_IS);
		if (result != CURLUE_OK) {
			throw IOException("Failed to construct curl request URL: %s", curl_url_strerror(result));
		}
	}

	static CURLRequestHeaders TransformHeadersCurl(const HTTPHeaders &header_map, const HTTPParams &params) {
		CURLRequestHeaders curl_headers;
		for (auto &entry : header_map) {
			curl_headers.Add(entry.first, entry.second);
		}
		for (auto &entry : params.extra_headers) {
			curl_headers.Add(entry.first, entry.second);
		}
		return curl_headers;
	}

	void ResetRequestInfo() {
		if (!curl) {
			throw IOException("Curl client must be reinitialized after failed callback configuration");
		}
		// clear headers after transform
		request_info->header_collection.clear();
		// reset request info.
		request_info->body = "";
		request_info->url = "";
		request_info->response_code = 0;
	}

	std::unique_ptr<HTTPResponse> TransformResponseCurl(CURLcode res, bool include_body = true) {
		auto status_code = HTTPUtil::ToStatusCode(request_info->response_code);
		auto response = std::make_unique<HTTPResponse>(status_code);
		if (res != CURLcode::CURLE_OK) {
			response->request_error = curl_easy_strerror(res);
			long request_size = 0; // NOLINT(google-runtime-int): required by curl_easy_getinfo
			response->unsent =
			    curl_easy_getinfo(*curl, CURLINFO_REQUEST_SIZE, &request_size) == CURLE_OK && request_size == 0;
			return response;
		}
		if (include_body) {
			response->body = std::move(request_info->body);
		}
		response->url = request_info->url;
		response->reason = HTTPUtil::GetStatusMessage(status_code);
		if (!request_info->header_collection.empty()) {
			auto &response_headers = request_info->header_collection.back();
			for (auto &header : response_headers) {
				// We should not return __RESPONSE_STATUS__ to the user. It's only there for debugging.
				if (header.first == "__RESPONSE_STATUS__") {
					continue;
				}
				for (const auto &value : response_headers.GetHeaderValues(header.first)) {
					response->headers.Append(header.first, value);
				}
			}
		}
		// ResetRequestInfo();
		return response;
	}

	std::unique_ptr<HTTPResponse> TransformBufferedResponseCurl(CURLcode res) {
		const auto bytes_received = request_info->body.size();
		auto response = TransformResponseCurl(res);
		if (state) {
			state->RecordBytesReceived(bytes_received);
		}
		return response;
	}

	static size_t BodyWriteCallback(char *contents, size_t size, size_t nmemb, void *userp) {
		auto total_size = size * nmemb;
		static_cast<HTTPFSCurlClient *>(userp)->AppendBody(char_ptr_cast(contents), total_size);
		return total_size;
	}

	void AppendBody(const char *data, idx_t size) {
		auto &body = request_info->body;
		if (body.empty()) {
			curl_off_t content_length = -1;
			if (curl_easy_getinfo(*curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &content_length) == CURLE_OK &&
			    content_length > 0) {
				body.reserve(NumericCast<idx_t>(content_length));
			}
		}
		body.append(data, size);
	}

	static void InitCurlGlobal() {
		auto &state = GetCURLGlobalState();
		absl::MutexLock lock(state.lock);
		if (state.client_count == 0) {
			auto result = curl_global_init(CURL_GLOBAL_DEFAULT);
			if (result != CURLE_OK) {
				throw IOException("Failed to initialize curl: %s", curl_easy_strerror(result));
			}
		}
		++state.client_count;
	}

	static CURLU *NewBaseUrl() {
		InitCurlGlobal();
		return curl_url();
	}

	static void DestroyCurlGlobal() {
		// TODO: when to call curl_global_cleanup()
		// calling it on client destruction causes SSL errors when verification is on (due to many requests).
		// --state.client_count;
		// if (state.client_count == 0) {
		// 	curl_global_cleanup();
		// }
	}

private:
	std::unique_ptr<CURLHandle> curl;
	optional_ptr<HTTPState> state;
	std::unique_ptr<RequestInfo> request_info;
	CURLURLHandle curl_base_url;
	//! Reuse domain used to configure the current connection.
	optional_idx transport_reuse_domain;
	std::string resolved_cert_file_path;
};

std::unique_ptr<HTTPClient> HTTPFSCurlUtil::InitializeClient(HTTPParams &http_params, const std::string &proto_host_port) {
	auto &httpfs_params = http_params.Cast<HTTPFSParams>();
	httpfs_params.PrepareTransportReuseDomain();
	if (connection_caching_enabled && http_params.logger &&
	    http_params.logger->ShouldLog(HTTPFSInfoLogType::NAME, HTTPFSInfoLogType::LEVEL)) {
		http_params.logger->WriteLog(HTTPFSInfoLogType::NAME, HTTPFSInfoLogType::LEVEL,
		                             HTTPFSInfoLogType::ConstructLogMessage("connection_cache_miss", proto_host_port));
	}
	auto client = std::make_unique<HTTPFSCurlClient>(httpfs_params, proto_host_port);
	return std::move(client);
}

HTTPFSCurlUtil::HTTPFSCurlUtil(bool connection_caching_enabled_p)
    : connection_caching_enabled(connection_caching_enabled_p) {
}

bool HTTPFSCurlUtil::GetDefaultVerifySSL(const HTTPFSParams &params) const {
	return params.enable_curl_server_cert_verification;
}

HTTPTransportReusePolicy HTTPFSCurlUtil::GetTransportReusePolicy() const {
	return connection_caching_enabled ? HTTPTransportReusePolicy::SHARED : HTTPTransportReusePolicy::EPHEMERAL;
}

std::string HTTPFSCurlUtil::GetName() const {
	return "HTTPFS-Curl";
}

} // namespace duckdb
