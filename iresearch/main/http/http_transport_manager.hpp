//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/http/http_transport_manager.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/http/http_client_pool.hpp"
#include <absl/synchronization/mutex.h>

namespace duckdb {

struct DBConfig;
struct HTTPTransportManagerTestHelper;

//! Owns provider publication and bounded HTTP clients for one DatabaseInstance.
//! Sessions and managed parameters borrow the owning DatabaseInstance lifetime.
//! Managed reuse always requires an exact origin and HTTPTransportConfig match.
//! Provider reuse domains and CanReuse may restrict this further, never bypass it.
class HTTPTransportManager {
public:
	class Session {
	public:
		DUCKDB_API Session(Session &&other) noexcept;
		Session(const Session &) = delete;
		Session &operator=(const Session &) = delete;
		DUCKDB_API ~Session();

	private:
		friend class HTTPTransportManager;

		Session(HTTPTransportManager &manager, HTTPTransportManagerState &state, idx_t session_id,
		        std::unique_ptr<HTTPParams> params);

	public:
		DUCKDB_API HTTPParams &Parameters();
		DUCKDB_API std::unique_ptr<HTTPResponse> Request(BaseRequest &request);
		DUCKDB_API void Invalidate() noexcept;

	private:
		void Reset() noexcept;

	private:
		//! Manager borrowed from the owning DatabaseInstance.
		optional_ptr<HTTPTransportManager> manager;
		//! Provider publication captured when the session was initialized.
		optional_ptr<HTTPTransportManagerState> state;
		//! Unique non-recycled identity issued by the manager.
		idx_t session_id = DConstants::INVALID_INDEX;
		//! Parameters owned for the lifetime of this session.
		std::unique_ptr<HTTPParams> params;
	};

public:
	DUCKDB_API ~HTTPTransportManager();

	//! Retire excess idle clients and discard excess active clients on release
	DUCKDB_API void SetCapacity(idx_t capacity) ABSL_LOCKS_EXCLUDED(lock);
	DUCKDB_API idx_t GetCapacity() const ABSL_LOCKS_EXCLUDED(lock);
	DUCKDB_API static idx_t AutomaticCapacity(const DBConfig &config);
	DUCKDB_API static idx_t AutomaticCapacity(const DBConfig &config, int64_t async_threads);

private:
	explicit HTTPTransportManager(const std::shared_ptr<HTTPUtil> &initial_http_util);

public:
	DUCKDB_API Session CreateSession(ClientContext &context, const std::string &path) ABSL_LOCKS_EXCLUDED(lock);
	DUCKDB_API Session CreateSession(optional_ptr<FileOpener> opener, optional_ptr<FileOpenerInfo> info)
	    ABSL_LOCKS_EXCLUDED(lock);

private:
	using ClientKey = HTTPClientPool::ClientKey;
	using BucketHandle = HTTPClientPool::BucketHandle;
	using Reservation = HTTPClientPool::Reservation;
	using IdleFilter = HTTPClientPool::IdleFilter;

	class Lease {
	public:
		Lease(Lease &&other) noexcept;
		Lease(const Lease &) = delete;
		Lease &operator=(const Lease &) = delete;
		Lease &operator=(Lease &&other) = delete;
		~Lease();

	private:
		friend class HTTPTransportManager;

		Lease(HTTPTransportManager &manager, HTTPTransportManagerState &state, BucketHandle bucket,
		      std::unique_ptr<HTTPClient> client);

	public:
		std::unique_ptr<HTTPClient> &Client();
		void InvalidateClient() noexcept;

	private:
		void Reset() noexcept;

	private:
		//! Manager borrowed from the owning DatabaseInstance.
		optional_ptr<HTTPTransportManager> manager;
		//! Provider publication captured by the creating session.
		optional_ptr<HTTPTransportManagerState> state;
		//! Stable bucket accounting for this reusable reservation.
		BucketHandle bucket;
		//! Client held exclusively by the synchronous request.
		std::unique_ptr<HTTPClient> client;
		//! Whether this request may return its client to the idle pool.
		bool reusable = true;
	};

	struct SessionReservation {
		//! Provider publication captured for the new session.
		optional_ptr<HTTPTransportManagerState> state;
		//! Unique non-recycled identity reserved for the new session.
		idx_t session_id = DConstants::INVALID_INDEX;
	};

private:
	friend struct DBConfig;
	friend class DatabaseInstance;
	friend struct HTTPTransportManagerTestHelper;

	//! Database lifecycle helpers.
	static std::unique_ptr<HTTPTransportManager> Create(const std::shared_ptr<HTTPUtil> &initial_http_util);
	void Initialize(const DBConfig &config) ABSL_LOCKS_EXCLUDED(lock);
	void Close() noexcept ABSL_LOCKS_EXCLUDED(lock);
	static idx_t CalculateCapacity(idx_t system_concurrency, optional_idx file_descriptor_limit,
	                               idx_t io_concurrency = 0);
	static optional_idx GetFileDescriptorLimit();
	static bool AdvanceConnectionEpoch(uint64_t &connection_epoch, bool &reuse_poisoned) noexcept;
	void SetHTTPUtil(const std::shared_ptr<HTTPUtil> &new_http_util) ABSL_LOCKS_EXCLUDED(lock);
	HTTPUtil &GetHTTPUtil() const ABSL_LOCKS_EXCLUDED(lock);

	//! Session lifecycle helpers.
	void ValidateDatabase(DatabaseInstance &db) const;
	SessionReservation ReserveSession() ABSL_LOCKS_EXCLUDED(lock);
	Session FinishSession(SessionReservation reservation, std::unique_ptr<HTTPParams> params) ABSL_LOCKS_EXCLUDED(lock);
	void DestroySession(idx_t session_id) noexcept ABSL_LOCKS_EXCLUDED(lock);
	void Invalidate(optional_ptr<HTTPTransportManagerState> state) noexcept ABSL_LOCKS_EXCLUDED(lock);

	//! Request lifecycle helpers.
	std::unique_ptr<HTTPResponse> PerformRequest(Session &session, BaseRequest &request) ABSL_LOCKS_EXCLUDED(lock);
	Lease Acquire(Session &session, HTTPParams &params, const std::string &origin) ABSL_LOCKS_EXCLUDED(lock);
	Reservation ReserveClientLocked(HTTPTransportManagerState &state, ClientKey key, const std::string &origin,
	                                const HTTPTransportConfig &transport_config,
	                                std::unique_lock<absl::Mutex> &guard) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void PrepareClient(Reservation &reservation, HTTPTransportManagerState &state, HTTPParams &params,
	                   const std::string &origin) ABSL_LOCKS_EXCLUDED(lock);
	void Release(Lease &lease) noexcept ABSL_LOCKS_EXCLUDED(lock);
	void DropReservation(std::unique_ptr<HTTPClient> client, BucketHandle bucket) noexcept ABSL_LOCKS_EXCLUDED(lock);

	//! Lock-held state helpers.
	void ValidateStateLocked(const HTTPTransportManagerState &state) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	bool IsStateValidLocked(const HTTPTransportManagerState &state) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	bool CanReturnClientLocked(const Lease &lease, bool cleanup_succeeded) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

	//! Idle disposal helpers.
	void DisposeIdle(IdleFilter filter, idx_t first = DConstants::INVALID_INDEX, uint64_t second = 0) noexcept
	    ABSL_LOCKS_EXCLUDED(lock);

private:
	//! Protects all mutable manager state below.
	mutable absl::Mutex lock;
	//! Retained provider publications indexed by provider epoch.
	std::vector<std::unique_ptr<HTTPTransportManagerState>> providers ABSL_GUARDED_BY(lock);
	//! Client storage, admission and reservation accounting under the manager lock.
	HTTPClientPool clients ABSL_GUARDED_BY(lock);
	//! Provider epoch selected for new sessions.
	idx_t current_provider_epoch ABSL_GUARDED_BY(lock) = 0;
	//! Next non-recycled manager session identity.
	idx_t next_session_id ABSL_GUARDED_BY(lock) = 1;
	//! Whether Configure installed the capacity and bucket indexes.
	bool initialized ABSL_GUARDED_BY(lock) = false;
};

} // namespace duckdb
