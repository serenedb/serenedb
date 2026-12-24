#pragma once

#include <absl/synchronization/mutex.h>

#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <string>
#include <thread>

#include "iresearch/database_connector/pool/acquire_mode.hpp"
#include "iresearch/database_connector/pool/cached_connection.hpp"
#include "iresearch/database_connector/pool/connection_pool_config.hpp"
#include "iresearch/database_connector/pool/pooled_connection.hpp"
#include "iresearch/database_connector/pool/thread_local_connection_cache.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
class ClientContext;
} // namespace duckdb

namespace dbconnector {
namespace pool {

template <typename ConnectionT>
class ConnectionPool : public std::enable_shared_from_this<ConnectionPool<ConnectionT>> {
public:
	ConnectionPool(ConnectionPoolConfig config = ConnectionPoolConfig());
	virtual ~ConnectionPool();

	PooledConnection<ConnectionT> Acquire(duckdb::optional_ptr<duckdb::ClientContext> context);
	PooledConnection<ConnectionT> WaitAcquire(duckdb::optional_ptr<duckdb::ClientContext> context);
	PooledConnection<ConnectionT> TryAcquire();
	PooledConnection<ConnectionT> ForceAcquire();

	bool IsShutdown() const;
	void Shutdown();

	AcquireMode GetAcquireMode() const;
	void SetAcquireMode(AcquireMode mode);
	void SetAcquireMode(std::string_view mode_str);

	uint64_t GetMaxConnections() const;
	void SetMaxConnections(uint64_t new_max);
	uint64_t GetWaitTimeoutMillis() const;
	void SetWaitTimeoutMillis(uint64_t timeout_millis);

	uint64_t GetAvailableConnections() const;
	uint64_t GetTotalConnections() const;

	uint64_t GetCacheHits() const;
	uint64_t GetCacheMisses() const;
	uint64_t GetTryFailures() const;

	bool IsThreadLocalCacheEnabled() const;
	void SetThreadLocalCacheEnabled(bool enabled);
	uint64_t GetThreadLocalCacheHits() const;
	uint64_t GetThreadLocalCacheMisses() const;

	uint64_t GetMaxLifetimeMillis() const;
	void SetMaxLifetimeMillis(uint64_t new_max_lifetime_millis);
	uint64_t GetIdleTimeoutMillis() const;
	void SetIdleTimeoutMillis(uint64_t new_idle_timeout_millis);

	bool IsReaperRunning() const;
	bool EnsureReaperRunning();
	void ShutdownReaper();
	uint64_t GetReaperPeriodMillis() const;

	uint64_t PinConnection(PooledConnection<ConnectionT> conn);
	PooledConnection<ConnectionT> UnpinConnection(uint64_t conn_id);
	uint64_t GetPinnedConnections() const;

	std::string GetHealthCheckQuery() const;
	void SetHealthCheckQuery(std::string_view query);

protected:
	virtual std::unique_ptr<ConnectionT> CreateNewConnection() = 0;
	virtual bool CheckConnectionHealthy(ConnectionT &conn) = 0;
	virtual void ResetConnection(ConnectionT &conn) = 0;
	virtual bool TryRecoverConnection(ConnectionT &) {
		return false;
	}

private:
	friend class PooledConnection<ConnectionT>;
	friend struct ThreadLocalConnectionCache<ConnectionT>;

	static ThreadLocalConnectionCache<ConnectionT> &GetThreadLocalCache() {
		static thread_local ThreadLocalConnectionCache<ConnectionT> cache;
		return cache;
	}

	void Return(std::unique_ptr<ConnectionT> conn, std::chrono::steady_clock::time_point created_at);
	void Discard();

	bool TimeoutEnabled() const;
	std::chrono::steady_clock::time_point GetNowForTimeoutPurposes();
	static bool TimePointExpired(std::chrono::steady_clock::time_point point, uint64_t timeout_millis,
	                             std::chrono::steady_clock::time_point now);
	bool IsExpired(const CachedConnection<ConnectionT> &cached_conn, std::chrono::steady_clock::time_point now) const;
	bool IsExpired(std::chrono::steady_clock::time_point created_at, std::chrono::steady_clock::time_point now) const;
	bool CheckConnectionNotExpiredAndHealthy(CachedConnection<ConnectionT> &cached_conn,
	                                         std::chrono::steady_clock::time_point now) ABSL_LOCKS_EXCLUDED(pool_lock);
	CachedConnection<ConnectionT> PopAvailable() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock);
	PooledConnection<ConnectionT> CreatePooledConnection(std::chrono::steady_clock::time_point now)
	    ABSL_LOCKS_EXCLUDED(pool_lock);
	uint64_t CalcReaperSleepSeconds() const;
	void ReaperLoop() ABSL_LOCKS_EXCLUDED(pool_lock);
	std::thread StopReaper() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock);

	CachedConnection<ConnectionT> TryAcquireFromThreadLocal(std::chrono::steady_clock::time_point now);
	bool TryReturnToThreadLocal(std::unique_ptr<ConnectionT> &conn, std::chrono::steady_clock::time_point created_at,
	                            std::chrono::steady_clock::time_point returned_at);
	void ReturnFromThreadLocalCache(CachedConnection<ConnectionT> cached_conn);
	void DecrementTotalConnections() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock);
	bool IsPoolDisabled();

	mutable absl::Mutex pool_lock;

	// function-scoped use only for config access
	mutable absl::Mutex config_lock;

	std::atomic<AcquireMode> acquire_mode {AcquireMode::FORCE};

	std::atomic<uint64_t> max_connections {0};
	std::atomic<uint64_t> wait_timeout_millis {0};

	std::deque<CachedConnection<ConnectionT>> available ABSL_GUARDED_BY(pool_lock);
	std::atomic<uint64_t> available_connections {0};
	std::atomic<uint64_t> total_connections {0};
	std::atomic<bool> shutdown_flag {false};

	std::atomic<uint64_t> cache_hits {0};
	std::atomic<uint64_t> cache_misses {0};
	std::atomic<uint64_t> try_failures {0};

	std::atomic<uint64_t> max_lifetime_millis {0};
	std::atomic<uint64_t> idle_timeout_millis {0};

	std::thread reaper_thread ABSL_GUARDED_BY(pool_lock);
	std::atomic<bool> reaper_shutdown_flag {true};

	std::atomic<bool> tl_cache_enabled {false};
	std::atomic<uint64_t> tl_cache_hits {0};
	std::atomic<uint64_t> tl_cache_misses {0};

	mutable absl::Mutex pinned_connections_lock;
	irs::containers::FlatHashMap<uint64_t, PooledConnection<ConnectionT>>
	    pinned_connections ABSL_GUARDED_BY(pinned_connections_lock);

	std::string health_check_query ABSL_GUARDED_BY(config_lock);
};

} // namespace pool
} // namespace dbconnector
