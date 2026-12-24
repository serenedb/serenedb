#pragma once

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/database_connector/pool/connection_pool.hpp"
#include "iresearch/database_connector/pool/connection_pool_config.hpp"
#include "iresearch/database_connector/pool/pool_exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace dbconnector {
namespace pool {

template <typename ConnectionT>
ConnectionPool<ConnectionT>::ConnectionPool(ConnectionPoolConfig config)
    : acquire_mode(config.acquire_mode), max_connections(config.max_connections),
      wait_timeout_millis(config.wait_timeout_millis), max_lifetime_millis(config.max_lifetime_millis),
      idle_timeout_millis(config.idle_timeout_millis), tl_cache_enabled(config.tl_cache_enabled),
      health_check_query(config.health_check_query) {
	if (config.start_reaper_thread) {
		EnsureReaperRunning();
	}
}

template <typename ConnectionT>
ConnectionPool<ConnectionT>::~ConnectionPool() {
	Shutdown();
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::Shutdown() {
	std::thread reaper;
	{
		const absl::MutexLock lock(pool_lock);
		reaper = StopReaper();
		if (!shutdown_flag.load(std::memory_order_relaxed)) {
			shutdown_flag.store(true, std::memory_order_relaxed);
			available.clear();
			available_connections.store(available.size(), std::memory_order_relaxed);
		}
	}
	if (reaper.joinable()) {
		reaper.join();
	}
	//! Other threads' TL caches self-cleanup via ThreadLocalConnectionCache destructors
	//! (owner.lock() returns nullptr after pool destruction).
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsShutdown() const {
	return shutdown_flag.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
CachedConnection<ConnectionT>
ConnectionPool<ConnectionT>::TryAcquireFromThreadLocal(std::chrono::steady_clock::time_point now) {
	if (!tl_cache_enabled.load(std::memory_order_relaxed)) {
		return CachedConnection<ConnectionT>();
	}

	auto &cache = GetThreadLocalCache();
	auto cached_owner = cache.owner.lock();
	if (!cached_owner || cached_owner.get() != this) {
		if (!cached_owner && cache.cached_conn) {
			cache.Clear();
		}
		tl_cache_misses.fetch_add(1, std::memory_order_relaxed);
		return CachedConnection<ConnectionT>();
	}

	if (!cache.available || !cache.cached_conn) {
		tl_cache_misses.fetch_add(1, std::memory_order_relaxed);
		return CachedConnection<ConnectionT>();
	}

	if (IsExpired(cache.cached_conn, now)) {
		cache.Clear();
		tl_cache_misses.fetch_add(1, std::memory_order_relaxed);
		return CachedConnection<ConnectionT>();
	}

	if (!CheckConnectionHealthy(cache.cached_conn.GetConnection())) {
		cache.Clear();
		tl_cache_misses.fetch_add(1, std::memory_order_relaxed);
		return CachedConnection<ConnectionT>();
	}

	cache.available = false;
	tl_cache_hits.fetch_add(1, std::memory_order_relaxed);
	return std::move(cache.cached_conn);
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::TryReturnToThreadLocal(std::unique_ptr<ConnectionT> &conn,
                                                         std::chrono::steady_clock::time_point created_at,
                                                         std::chrono::steady_clock::time_point returned_at) {
	if (!tl_cache_enabled.load(std::memory_order_relaxed)) {
		return false;
	}

	auto &cache = GetThreadLocalCache();
	auto cached_owner = cache.owner.lock();
	if (cached_owner && cached_owner.get() != this) {
		return false;
	}

	if (cache.cached_conn) {
		return false;
	}

	const absl::MutexLock lock(pool_lock);
	if (shutdown_flag.load(std::memory_order_relaxed)) {
		return false;
	}
	if (total_connections.load(std::memory_order_relaxed) >= max_connections.load(std::memory_order_relaxed) &&
	    available.empty()) {
		return false;
	}
	cache.cached_conn = CachedConnection<ConnectionT>(std::move(conn), created_at, returned_at);
	cache.owner = this->shared_from_this();
	cache.available = true;
	return true;
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::ReturnFromThreadLocalCache(CachedConnection<ConnectionT> cached_conn) {
	if (!cached_conn) {
		return;
	}

	auto now = GetNowForTimeoutPurposes();
	bool expired = IsExpired(cached_conn, now);

	const absl::MutexLock lock(pool_lock);
	if (expired || shutdown_flag.load(std::memory_order_relaxed) ||
	    total_connections.load(std::memory_order_relaxed) > max_connections.load(std::memory_order_relaxed)) {
		DecrementTotalConnections();
		return;
	}
	available.emplace_back(std::move(cached_conn));
	available_connections.store(available.size(), std::memory_order_relaxed);
}

template <typename ConnectionT>
PooledConnection<ConnectionT>
ConnectionPool<ConnectionT>::Acquire(duckdb::optional_ptr<duckdb::ClientContext> context) {
	bool pool_disabled = false;
	AcquireMode mode = AcquireMode::FORCE;
	{
		const absl::MutexLock lock(pool_lock);
		pool_disabled = IsPoolDisabled();
		mode = GetAcquireMode();
	}

	if (pool_disabled) {
		return ForceAcquire();
	}

	switch (mode) {
	case AcquireMode::FORCE:
		return ForceAcquire();
	case AcquireMode::WAIT:
		return WaitAcquire(context);
	case AcquireMode::TRY:
		return TryAcquire();
	default:
		throw PoolException(absl::StrCat("Invalid unsupported acquire mode: ", static_cast<int>(mode)));
	}
}

template <typename ConnectionT>
PooledConnection<ConnectionT>
ConnectionPool<ConnectionT>::WaitAcquire(duckdb::optional_ptr<duckdb::ClientContext> context) {
	{
		const absl::MutexLock lock(pool_lock);
		if (IsPoolDisabled()) {
			throw PoolException("Connection pool is disabled (pool_size=0). Use "
			                    "the force acquire mode to create connections without pooling.");
		}
	}

	auto now = GetNowForTimeoutPurposes();
	auto tl_conn = TryAcquireFromThreadLocal(now);
	if (tl_conn) {
		cache_hits.fetch_add(1, std::memory_order_relaxed);
		return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(tl_conn));
	}

	const auto deadline = std::chrono::steady_clock::now() +
	                      std::chrono::milliseconds(wait_timeout_millis.load(std::memory_order_relaxed));
	duckdb::InterruptFlag interrupted(context ? &context->GetSchedulerAccount()->interrupts : nullptr, pool_lock);

	while (true) {
		CachedConnection<ConnectionT> cached_conn;
		{
			const absl::MutexLock lock(pool_lock);
			const auto ready = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock) {
				return shutdown_flag.load(std::memory_order_relaxed) || !available.empty() ||
				       total_connections.load(std::memory_order_relaxed) <
				           max_connections.load(std::memory_order_relaxed);
			};
			if (!ready()) {
				const auto settled = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock) {
					return ready() || interrupted.Raised();
				};
				auto left = absl::FromChrono(deadline - std::chrono::steady_clock::now());
				if (context) {
					left = std::min(left, context->TimeLeft());
				}
				duckdb::TaskScheduler::BlockingScope blocking;
				pool_lock.AwaitWithTimeout(absl::Condition(&settled), left);
			}
			if (!ready()) {
				if (context) {
					context->InterruptCheck();
				}
				throw PoolException(absl::StrCat("Connection pool timeout: all ",
				                                 max_connections.load(std::memory_order_relaxed),
				                                 " connections in use, waited ",
				                                 wait_timeout_millis.load(std::memory_order_relaxed), "ms"));
			}
			if (shutdown_flag.load(std::memory_order_relaxed)) {
				throw PoolException("Connection pool has been shut down");
			}
			if (available.empty()) {
				total_connections.fetch_add(1, std::memory_order_relaxed);
				break;
			}
			cached_conn = PopAvailable();
		}

		now = GetNowForTimeoutPurposes();
		bool healthy = CheckConnectionNotExpiredAndHealthy(cached_conn, now);

		const absl::MutexLock lock(pool_lock);
		if (shutdown_flag.load(std::memory_order_relaxed)) {
			DecrementTotalConnections();
			throw PoolException("Connection pool has been shut down");
		}

		if (healthy) {
			cache_hits.fetch_add(1, std::memory_order_relaxed);
			return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(cached_conn));
		}
		DecrementTotalConnections();
	}

	return CreatePooledConnection(now);
}

template <typename ConnectionT>
PooledConnection<ConnectionT> ConnectionPool<ConnectionT>::TryAcquire() {
	{
		const absl::MutexLock lock(pool_lock);
		if (IsPoolDisabled()) {
			throw PoolException("Connection pool is disabled (pool_size=0). Use "
			                    "the force acquire mode to create connections without pooling.");
		}
	}

	auto now = GetNowForTimeoutPurposes();

	auto tl_conn = TryAcquireFromThreadLocal(now);
	if (tl_conn) {
		cache_hits.fetch_add(1, std::memory_order_relaxed);
		return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(tl_conn));
	}

	while (true) {
		CachedConnection<ConnectionT> cached_conn;
		{
			const absl::MutexLock lock(pool_lock);
			if (shutdown_flag.load(std::memory_order_relaxed)) {
				return PooledConnection<ConnectionT>();
			}
			if (available.empty()) {
				if (total_connections.load(std::memory_order_relaxed) >=
				    max_connections.load(std::memory_order_relaxed)) {
					try_failures.fetch_add(1, std::memory_order_relaxed);
					return PooledConnection<ConnectionT>();
				}
				total_connections.fetch_add(1, std::memory_order_relaxed);
				break;
			}
			cached_conn = PopAvailable();
		}

		bool healthy = CheckConnectionNotExpiredAndHealthy(cached_conn, now);

		const absl::MutexLock lock(pool_lock);
		if (shutdown_flag.load(std::memory_order_relaxed)) {
			DecrementTotalConnections();
			return PooledConnection<ConnectionT>();
		}

		if (healthy) {
			cache_hits.fetch_add(1, std::memory_order_relaxed);
			return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(cached_conn));
		}
		DecrementTotalConnections();
	}

	return CreatePooledConnection(now);
}

template <typename ConnectionT>
PooledConnection<ConnectionT> ConnectionPool<ConnectionT>::ForceAcquire() {
	auto now = GetNowForTimeoutPurposes();

	// We return the thread-local connection even if the running pool was disabled
	// by setting max_conn = 0.
	auto tl_conn = TryAcquireFromThreadLocal(now);
	if (tl_conn) {
		cache_hits.fetch_add(1, std::memory_order_relaxed);
		return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(tl_conn));
	}

	bool pooling_disabled = false;
	{
		const absl::MutexLock lock(pool_lock);
		if (shutdown_flag.load(std::memory_order_relaxed)) {
			throw PoolException("Connection pool has been shut down");
		}
		pooling_disabled = IsPoolDisabled();
	}

	if (pooling_disabled) {
		cache_misses.fetch_add(1, std::memory_order_relaxed);
		auto conn = CreateNewConnection();
		return PooledConnection<ConnectionT>(nullptr, std::move(conn), now);
	}

	while (true) {
		CachedConnection<ConnectionT> cached_conn;
		{
			const absl::MutexLock lock(pool_lock);
			if (shutdown_flag.load(std::memory_order_relaxed)) {
				throw PoolException("Connection pool has been shut down");
			}
			if (available.empty()) {
				total_connections.fetch_add(1, std::memory_order_relaxed);
				break;
			}
			cached_conn = PopAvailable();
		}

		bool healthy = CheckConnectionNotExpiredAndHealthy(cached_conn, now);

		const absl::MutexLock lock(pool_lock);
		if (shutdown_flag.load(std::memory_order_relaxed)) {
			DecrementTotalConnections();
			throw PoolException("Connection pool has been shut down");
		}

		if (healthy) {
			cache_hits.fetch_add(1, std::memory_order_relaxed);
			return PooledConnection<ConnectionT>(this->shared_from_this(), std::move(cached_conn));
		}
		DecrementTotalConnections();
	}

	return CreatePooledConnection(now);
}

template <typename ConnectionT>
PooledConnection<ConnectionT>
ConnectionPool<ConnectionT>::CreatePooledConnection(std::chrono::steady_clock::time_point now) {
	absl::Cleanup release = [this] {
		const absl::MutexLock lock(pool_lock);
		DecrementTotalConnections();
	};
	cache_misses.fetch_add(1, std::memory_order_relaxed);
	PooledConnection<ConnectionT> result(this->shared_from_this(), CreateNewConnection(), now);
	std::move(release).Cancel();
	return result;
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::Return(std::unique_ptr<ConnectionT> conn,
                                         std::chrono::steady_clock::time_point created_at) {
	if (!conn) {
		return;
	}

	auto now = GetNowForTimeoutPurposes();

	if (IsExpired(created_at, now)) {
		Discard();
		return;
	}

	if (!CheckConnectionHealthy(*conn)) {
		if (!TryRecoverConnection(*conn)) {
			Discard();
			return;
		}
	}

	try {
		ResetConnection(*conn);
	} catch (...) {
		Discard();
		return;
	}

	if (TryReturnToThreadLocal(conn, created_at, now)) {
		return;
	}

	const absl::MutexLock lock(pool_lock);
	if (shutdown_flag.load(std::memory_order_relaxed)) {
		DecrementTotalConnections();
		return;
	}
	if (total_connections.load(std::memory_order_relaxed) > max_connections.load(std::memory_order_relaxed)) {
		DecrementTotalConnections();
		return;
	}
	CachedConnection<ConnectionT> cached_conn(std::move(conn), created_at, now);
	available.emplace_back(std::move(cached_conn));
	available_connections.store(available.size(), std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::Discard() {
	const absl::MutexLock lock(pool_lock);
	DecrementTotalConnections();
}

template <typename ConnectionT>
AcquireMode ConnectionPool<ConnectionT>::GetAcquireMode() const {
	return acquire_mode.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetAcquireMode(AcquireMode mode) {
	const absl::MutexLock lock(pool_lock);
	acquire_mode.store(mode, std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetAcquireMode(std::string_view mode_str) {
	AcquireMode mode = AcquireModeHelpers::FromString(mode_str);
	SetAcquireMode(mode);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetMaxConnections() const {
	return max_connections.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetMaxConnections(uint64_t new_max) {
	std::deque<CachedConnection<ConnectionT>> to_evict;
	const absl::MutexLock lock(pool_lock);
	this->max_connections.store(new_max, std::memory_order_relaxed);
	while (!available.empty() &&
	       total_connections.load(std::memory_order_relaxed) > max_connections.load(std::memory_order_relaxed)) {
		to_evict.push_back(std::move(available.back()));
		available.pop_back();
		available_connections.store(available.size(), std::memory_order_relaxed);
		DecrementTotalConnections();
	}
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetWaitTimeoutMillis() const {
	return wait_timeout_millis.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetWaitTimeoutMillis(uint64_t timeout_millis) {
	const absl::MutexLock lock(pool_lock);
	wait_timeout_millis.store(timeout_millis, std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetAvailableConnections() const {
	return available_connections.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetTotalConnections() const {
	return total_connections.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetCacheHits() const {
	return cache_hits.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetCacheMisses() const {
	return cache_misses.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetTryFailures() const {
	return try_failures.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetMaxLifetimeMillis(uint64_t new_max_lifetime_millis) {
	const absl::MutexLock lock(pool_lock);
	this->max_lifetime_millis.store(new_max_lifetime_millis, std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetMaxLifetimeMillis() const {
	return max_lifetime_millis.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetIdleTimeoutMillis(uint64_t new_idle_timeout_millis) {
	const absl::MutexLock lock(pool_lock);
	this->idle_timeout_millis.store(new_idle_timeout_millis, std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetIdleTimeoutMillis() const {
	return idle_timeout_millis.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::TimeoutEnabled() const {
	return max_lifetime_millis.load(std::memory_order_relaxed) > 0 ||
	       idle_timeout_millis.load(std::memory_order_relaxed) > 0;
}

template <typename ConnectionT>
std::chrono::steady_clock::time_point ConnectionPool<ConnectionT>::GetNowForTimeoutPurposes() {
	if (TimeoutEnabled()) {
		return std::chrono::steady_clock::now();
	} else {
		return std::chrono::steady_clock::time_point();
	}
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::TimePointExpired(std::chrono::steady_clock::time_point point, uint64_t timeout_millis,
                                                   std::chrono::steady_clock::time_point now) {
	if (now.time_since_epoch() == std::chrono::steady_clock::duration::zero()) {
		return false;
	}
	if (timeout_millis == 0) {
		return false;
	}
	int64_t age_signed_millis = std::chrono::duration_cast<std::chrono::milliseconds>(now - point).count();
	uint64_t age_millis = age_signed_millis > 0 ? static_cast<uint64_t>(age_signed_millis) : 0;
	return age_millis >= timeout_millis;
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsExpired(const CachedConnection<ConnectionT> &cached_conn,
                                            std::chrono::steady_clock::time_point now) const {
	if (now.time_since_epoch() == std::chrono::steady_clock::duration::zero()) {
		return false;
	}
	uint64_t max_lifetime_val = max_lifetime_millis.load(std::memory_order_relaxed);
	if (TimePointExpired(cached_conn.GetCreatedAt(), max_lifetime_val, now)) {
		return true;
	}
	uint64_t idle_timeout_val = idle_timeout_millis.load(std::memory_order_relaxed);
	if (TimePointExpired(cached_conn.GetReturnedAt(), idle_timeout_val, now)) {
		return true;
	}
	return false;
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsExpired(std::chrono::steady_clock::time_point created_at,
                                            std::chrono::steady_clock::time_point now) const {
	if (now.time_since_epoch() == std::chrono::steady_clock::duration::zero()) {
		return false;
	}
	uint64_t max_lifetime_val = max_lifetime_millis.load(std::memory_order_relaxed);
	return TimePointExpired(created_at, max_lifetime_val, now);
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::CheckConnectionNotExpiredAndHealthy(CachedConnection<ConnectionT> &cached_conn,
                                                                      std::chrono::steady_clock::time_point now) {
	return !IsExpired(cached_conn, now) && CheckConnectionHealthy(cached_conn.GetConnection());
}

template <typename ConnectionT>
CachedConnection<ConnectionT> ConnectionPool<ConnectionT>::PopAvailable() {
	auto cached_conn = std::move(available.front());
	available.pop_front();
	available_connections.store(available.size(), std::memory_order_relaxed);
	return cached_conn;
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::CalcReaperSleepSeconds() const {
	uint64_t sleep_seconds = 30;
	uint64_t max_lifetime_seconds = max_lifetime_millis.load(std::memory_order_relaxed) / 1000;
	uint64_t idle_timeout_seconds = idle_timeout_millis.load(std::memory_order_relaxed) / 1000;

	if (max_lifetime_seconds > 0 && idle_timeout_seconds > 0) {
		sleep_seconds = (std::min)(max_lifetime_seconds, idle_timeout_seconds);
	} else if (max_lifetime_seconds > 0) {
		sleep_seconds = max_lifetime_seconds;
	} else if (idle_timeout_seconds > 0) {
		sleep_seconds = idle_timeout_seconds;
	}

	sleep_seconds = (std::max<uint64_t>)(1, sleep_seconds / 2);
	sleep_seconds = (std::min<uint64_t>)(60, sleep_seconds);

	return sleep_seconds;
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::ReaperLoop() {
	const auto self = std::this_thread::get_id();
	while (true) {
		std::vector<CachedConnection<ConnectionT>> expired;
		const absl::MutexLock lock(pool_lock);
		const auto stopped = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock) {
			return reaper_thread.get_id() != self;
		};
		const auto slept_max_lifetime = max_lifetime_millis.load(std::memory_order_relaxed);
		const auto slept_idle_timeout = idle_timeout_millis.load(std::memory_order_relaxed);
		const auto woken = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(pool_lock) {
			return stopped() || max_lifetime_millis.load(std::memory_order_relaxed) != slept_max_lifetime ||
			       idle_timeout_millis.load(std::memory_order_relaxed) != slept_idle_timeout;
		};
		pool_lock.AwaitWithTimeout(absl::Condition(&woken), absl::Seconds(CalcReaperSleepSeconds()));
		if (stopped()) {
			return;
		}

		uint64_t max_lifetime_val = max_lifetime_millis.load(std::memory_order_relaxed);
		uint64_t idle_timeout_val = idle_timeout_millis.load(std::memory_order_relaxed);

		if (max_lifetime_val == 0 && idle_timeout_val == 0) {
			reaper_shutdown_flag.store(true, std::memory_order_release);
			return;
		}

		auto now = std::chrono::steady_clock::now();

		for (auto it = available.begin(); it != available.end();) {
			auto &cached_conn = *it;
			if (TimePointExpired(cached_conn.GetCreatedAt(), max_lifetime_val, now) ||
			    TimePointExpired(cached_conn.GetReturnedAt(), idle_timeout_val, now)) {
				expired.emplace_back(std::move(cached_conn));
				it = available.erase(it); // erase returns iterator to next element
				DecrementTotalConnections();
			} else {
				++it;
			}
		}
		available_connections.store(available.size(), std::memory_order_relaxed);
	}
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsReaperRunning() const {
	return !reaper_shutdown_flag.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::EnsureReaperRunning() {
	if (!TimeoutEnabled()) {
		return false;
	}

	std::thread exited;
	absl::Cleanup join = [&exited] {
		if (exited.joinable()) {
			exited.join();
		}
	};
	const absl::MutexLock lock(pool_lock);

	if (shutdown_flag.load(std::memory_order_relaxed)) {
		return false;
	}

	if (reaper_thread.joinable() && !reaper_shutdown_flag.load(std::memory_order_acquire)) {
		return true;
	}

	exited = std::move(reaper_thread);
	reaper_shutdown_flag.store(false, std::memory_order_release);
	this->reaper_thread = std::thread(&ConnectionPool<ConnectionT>::ReaperLoop, this);
	return true;
}

template <typename ConnectionT>
std::thread ConnectionPool<ConnectionT>::StopReaper() {
	if (!reaper_thread.joinable()) {
		return {};
	}
	reaper_shutdown_flag.store(true, std::memory_order_release);
	return std::move(reaper_thread);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::ShutdownReaper() {
	std::thread reaper;
	{
		const absl::MutexLock lock(pool_lock);
		reaper = StopReaper();
	}
	if (reaper.joinable()) {
		reaper.join();
	}
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetReaperPeriodMillis() const {
	return CalcReaperSleepSeconds() * 1000;
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetThreadLocalCacheHits() const {
	return tl_cache_hits.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetThreadLocalCacheMisses() const {
	return tl_cache_misses.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetThreadLocalCacheEnabled(bool enabled) {
	tl_cache_enabled.store(enabled, std::memory_order_relaxed);
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsThreadLocalCacheEnabled() const {
	return tl_cache_enabled.load(std::memory_order_relaxed);
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::DecrementTotalConnections() {
	// Note, this function is only called when holding the lock
	// it is not supposed to be atomic.
	if (total_connections.load(std::memory_order_relaxed) > 0) {
		total_connections.fetch_sub(1, std::memory_order_relaxed);
	}
}

template <typename ConnectionT>
bool ConnectionPool<ConnectionT>::IsPoolDisabled() {
	return GetMaxConnections() == 0;
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::PinConnection(PooledConnection<ConnectionT> conn) {
	if (!conn.OriginatesFrom(this)) {
		throw PoolException(absl::StrCat("Specified connection, ID: ", conn.Id(),
		                                 " does not originate from the specified attached database"));
	}
	if (!conn || conn.Id() == 0) {
		throw PoolException(absl::StrCat("Specified connection, ID:", conn.Id(), " is invalid"));
	}

	const absl::MutexLock guard(pinned_connections_lock);
	uint64_t conn_id = conn.Id();
	if (!pinned_connections.try_emplace(conn_id, std::move(conn)).second) {
		throw PoolException(absl::StrCat("Error inserting pinned connection, ID: ", conn_id));
	}
	return conn_id;
}

template <typename ConnectionT>
PooledConnection<ConnectionT> ConnectionPool<ConnectionT>::UnpinConnection(uint64_t conn_id) {
	const absl::MutexLock guard(pinned_connections_lock);
	auto it = pinned_connections.find(conn_id);
	if (it == pinned_connections.end()) {
		throw PoolException(
		    absl::StrCat("Pinned connection, ID: ", conn_id, " not found in the specified attached database"));
	}
	PooledConnection<ConnectionT> res = std::move(it->second);
	pinned_connections.erase(it);
	return res;
}

template <typename ConnectionT>
uint64_t ConnectionPool<ConnectionT>::GetPinnedConnections() const {
	const absl::ReaderMutexLock guard(pinned_connections_lock);
	return pinned_connections.size();
}

template <typename ConnectionT>
std::string ConnectionPool<ConnectionT>::GetHealthCheckQuery() const {
	const absl::ReaderMutexLock guard(config_lock);
	return health_check_query;
}

template <typename ConnectionT>
void ConnectionPool<ConnectionT>::SetHealthCheckQuery(std::string_view query) {
	const absl::MutexLock guard(config_lock);
	this->health_check_query = query;
}

} // namespace pool
} // namespace dbconnector
