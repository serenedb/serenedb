#pragma once

#include "iresearch/main/http/http_util.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/logging/log_type.hpp"
#include "iresearch/httpfs/http/httpfs_transport.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

class HTTPFSInfoLogType : public LogType {
public:
	HTTPFSInfoLogType() : LogType(NAME, LEVEL) {
	}

public:
	static std::string ConstructLogMessage(std::string_view type, std::string_view host, std::string_view payload = "") {
		if (payload.empty()) {
			return absl::StrCat("{\"type\":\"", type, "\",\"host\":\"", host, "\"}");
		}
		return absl::StrCat("{\"type\":\"", type, "\",\"host\":\"", host, "\",\"payload\":\"", payload, "\"}");
	}

public:
	static constexpr const char *NAME = "HTTPFSInfo";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;
};
class HTTPLogger;
class FileOpener;
struct FileOpenerInfo;
class HTTPState;
class HTTPFSUtil;
class HTTPException;
class HTTPRequestSession;
struct HTTPFSParams;

struct HTTPFSHeaderValue {
	static bool IsEmpty(std::string_view value) {
		return absl::c_all_of(value, [](char character) { return character == ' ' || character == '\t'; });
	}
};

struct HTTPFSParams : public HTTPParams {
public:
	explicit HTTPFSParams(HTTPUtil &http_util) : HTTPParams(http_util) {
	}

public:
	void RefreshTransportReuseDomain();
	void PrepareTransportReuseDomain();
	bool CanReuseTransport() const;
	bool VerifyServerCertificate() const;

public:
	static constexpr bool DEFAULT_ENABLE_SERVER_CERT_VERIFICATION = false;
	static constexpr uint64_t DEFAULT_HF_MAX_PER_PAGE = 0;
	static constexpr bool DEFAULT_FORCE_DOWNLOAD = false;
	static constexpr bool AUTO_FALLBACK_TO_FULL_DOWNLOAD = true;

	//! Runtime parameters; append new fields and propagate them to duckdb-wasm
	bool force_download = DEFAULT_FORCE_DOWNLOAD;
	bool auto_fallback_to_full_download = AUTO_FALLBACK_TO_FULL_DOWNLOAD;
	bool enable_server_cert_verification = DEFAULT_ENABLE_SERVER_CERT_VERIFICATION;
	bool enable_curl_server_cert_verification = true;
	idx_t hf_max_per_page = DEFAULT_HF_MAX_PER_PAGE;
	std::string ca_cert_file;
	std::string bearer_token;
	bool unsafe_disable_etag_checks {false};
	bool s3_version_id_pinning {false};
	//! Ignore response freshness when validation is disabled or legacy cache reuse is requested.
	bool override_response_cache_policy {false};
	std::shared_ptr<HTTPState> state;
	std::string user_agent = {""};
	idx_t force_download_threshold = 0;

private:
	friend class HTTPFSUtil;

	void SetTransportReuseConfig(const HTTPFSConnectionConfig &config, bool transport_reusable);

private:
	//! Exact configuration captured with the current reuse domain.
	HTTPFSConnectionConfig transport_reuse_config;
	//! Whether the captured domain may reuse a client.
	bool transport_reusable = false;
};

class HTTPFSUtil : public HTTPUtil {
public:
	std::unique_ptr<HTTPParams> InitializeParameters(optional_ptr<FileOpener> opener,
	                                            optional_ptr<FileOpenerInfo> info) override;
	//! Read HTTPFS settings without publishing a transport reuse domain.
	static std::unique_ptr<HTTPFSParams> InitializeRawParameters(HTTPFSUtil &http_util, optional_ptr<FileOpener> opener,
	                                                        optional_ptr<FileOpenerInfo> info);
	void LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response) override;
	HTTPTransportReusePolicy GetTransportReusePolicy() const override;

	static HTTPUtil &GetHTTPUtil(optional_ptr<FileOpener> opener);
	static const char *GetRequestMethod(RequestType request_type);
	static HTTPException GetHTTPStatusError(const HTTPResponse &response, RequestType request_type,
	                                        std::string_view operation, std::string_view display_url,
	                                        std::string_view details = {});

	std::string GetName() const override;

private:
	friend struct HTTPFSParams;

	void SetTransportReuseDomain(HTTPFSParams &params);
	virtual bool GetDefaultVerifySSL(const HTTPFSParams &params) const;

private:
	//! Bound retained proxy credentials and lookup cost; overflow domains cannot reuse clients.
	static constexpr idx_t MAX_TRANSPORT_REUSE_DOMAINS = 256;
	//! Protects transport domain interning.
	absl::Mutex transport_reuse_lock;
	//! Exact reusable configurations retained by this provider.
	std::vector<HTTPFSConnectionConfig> transport_reuse_domains ABSL_GUARDED_BY(transport_reuse_lock);
	//! Next non-recycled transport domain identity.
	idx_t next_transport_reuse_domain ABSL_GUARDED_BY(transport_reuse_lock) = 1;
};

#ifndef EMSCRIPTEN

class HTTPFSCurlUtil : public HTTPFSUtil {
public:
	explicit HTTPFSCurlUtil(bool connection_caching_enabled_p = true);

public:
	std::unique_ptr<HTTPClient> InitializeClient(HTTPParams &http_params, const std::string &proto_host_port) override;
	HTTPTransportReusePolicy GetTransportReusePolicy() const override;

	std::string GetName() const override;

private:
	bool GetDefaultVerifySSL(const HTTPFSParams &params) const override;

private:
	const bool connection_caching_enabled;
};

#endif

} // namespace duckdb
