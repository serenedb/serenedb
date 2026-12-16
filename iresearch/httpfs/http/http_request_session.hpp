#pragma once

#include "iresearch/common/helper.hpp"
#include "iresearch/main/http/http_transport_manager.hpp"
#include "iresearch/main/http/http_util.hpp"
#include <absl/synchronization/mutex.h>
#include <memory>
#include "iresearch/httpfs/http/httpfs_client.hpp"

namespace duckdb {

class HTTPRequestSession;
class HTTPState;
class Logger;

enum class HTTPRequestSnapshotType : uint8_t { HTTP, S3 };

struct HTTPConfiguredHeaders {
	std::string user_agent;
	irs::containers::NodeHashMap<std::string, std::string> extra_headers;
};

struct HTTPSessionRequest {
	HTTPHeaders headers;
	std::unique_ptr<HTTPFSParams> params;
	HTTPConfiguredHeaders configured_headers;
};

struct HTTPRequestSnapshot {
	explicit HTTPRequestSnapshot(const HTTPFSParams &params,
	                             HTTPRequestSnapshotType type_p = HTTPRequestSnapshotType::HTTP);
	virtual ~HTTPRequestSnapshot();

public:
	HTTPSessionRequest CreateRequest(HTTPHeaders headers = {}) const;
	const HTTPFSParams &Params() const {
		return params;
	}

	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast HTTP request snapshot - snapshot type mismatch"));
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast HTTP request snapshot - snapshot type mismatch"));
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	static constexpr HTTPRequestSnapshotType TYPE = HTTPRequestSnapshotType::HTTP;
	const HTTPRequestSnapshotType type;

private:
	const HTTPFSParams params;
};

struct CapturedHTTPRequestSnapshot {
	std::shared_ptr<const HTTPRequestSnapshot> snapshot;
};

struct HTTPRequestSnapshotPublication {
	CapturedHTTPRequestSnapshot current;
	bool published;
};

class HTTPRequestSession {
public:
	explicit HTTPRequestSession(std::shared_ptr<const HTTPRequestSnapshot> snapshot_p);
	HTTPRequestSession(HTTPTransportManager::Session transport_session_p,
	                   std::shared_ptr<const HTTPRequestSnapshot> snapshot_p);

public:
	static std::shared_ptr<HTTPRequestSession> Create(optional_ptr<FileOpener> opener, optional_ptr<FileOpenerInfo> info);

public:
	CapturedHTTPRequestSnapshot Capture() const ABSL_LOCKS_EXCLUDED(lock);
	HTTPRequestSnapshotPublication TryPublish(const std::shared_ptr<const HTTPRequestSnapshot> &expected,
	                                          std::shared_ptr<const HTTPRequestSnapshot> replacement) ABSL_LOCKS_EXCLUDED(lock);
	std::unique_ptr<HTTPResponse> Request(BaseRequest &request);
	void InvalidateConnections() noexcept;

private:
	mutable absl::Mutex lock;
	std::shared_ptr<const HTTPRequestSnapshot> current_snapshot ABSL_GUARDED_BY(lock);
	std::unique_ptr<HTTPTransportManager::Session> transport_session;
};

} // namespace duckdb
