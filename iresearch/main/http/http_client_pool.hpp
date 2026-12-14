//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/http/http_client_pool.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include <deque>
#include "iresearch/main/http/http_transport_config.hpp"
#include "iresearch/main/http/http_util.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

//! Client storage, FIFO admission and reservation accounting under the transport manager's mutex.
class HTTPClientPool {
public:
	struct ClientKey {
		bool operator==(const ClientKey &other) const;

		idx_t provider_epoch = DConstants::INVALID_INDEX;
		uint64_t connection_epoch = 0;
		idx_t session_id = DConstants::INVALID_INDEX;
		idx_t reuse_domain = 0;
		hash_t origin_hash = 0;
		hash_t transport_config_hash = 0;
	};

private:
	struct AdmissionWaiter {};

	struct ClientKeyHash {
		hash_t operator()(const ClientKey &key) const;
	};

	struct ClientBucket {
		ClientKey key;
		std::string origin;
		HTTPTransportConfig transport_config;
		std::vector<std::unique_ptr<HTTPClient>> idle_clients;
		//! Includes creating, leased, destroying, and idle clients.
		idx_t reserved_clients = 0;
		optional_idx non_empty_index;
	};

	using ClientBucketMap = std::unordered_multimap<ClientKey, ClientBucket, ClientKeyHash>;

public:
	class BucketHandle {
	public:
		BucketHandle() = default;
		bool IsValid() const;
		const ClientKey &GetKey() const;

	private:
		friend class HTTPClientPool;
		explicit BucketHandle(ClientBucket &bucket);
		optional_ptr<ClientBucket> bucket;
	};

	struct Reservation;

	//! Removed storage whose destruction must occur outside the manager lock.
	struct DetachedBucket {
	private:
		friend class HTTPClientPool;
		friend struct Reservation;
		ClientBucketMap::node_type node;
	};

	enum class ReservationKind : uint8_t { REUSE, NEW_CLIENT };
	enum class IdleFilter : uint8_t { PROVIDER, CONNECTION, SESSION, EXCESS, ALL };

	struct Reservation {
	public:
		//! Prepares exclusively owned storage outside the lock; returns whether adoption is needed.
		bool PrepareBucket(const std::string &origin, const HTTPTransportConfig &transport_config);

		BucketHandle bucket;
		std::unique_ptr<HTTPClient> client;
		ReservationKind kind = ReservationKind::NEW_CLIENT;
		//! The reservation's place among all of the pool's, which its client keeps (HTTPClient::reuse_order)
		uint64_t order = 0;

	private:
		friend class HTTPClientPool;
		ClientKey key;
		DetachedBucket bucket_node;
		bool cacheable = false;
		idx_t bucket_capacity = 0;
	};

public:
	HTTPClientPool() = default;
	explicit HTTPClientPool(idx_t capacity);

	//! May release the manager lock while waiting; reserve with refreshed parameters before unlocking.
	void WaitForAdmission(std::unique_lock<absl::Mutex> &guard, bool owns_capacity);
	void Close() noexcept;
	bool IsClosed() const;
	bool HasAdmissionResource() const;
	//! Reserve storage before increasing the admission limit
	void SetCapacity(idx_t new_capacity);
	idx_t GetCapacity() const;
	Reservation Reserve(const ClientKey &key, const std::string &origin, const HTTPTransportConfig &transport_config,
	                    bool cacheable);
	void AdoptPreparedBucket(Reservation &reservation);
	void Return(BucketHandle bucket, std::unique_ptr<HTTPClient> client);
	Reservation TakeIdleForDisposal(IdleFilter filter, idx_t first = DConstants::INVALID_INDEX, uint64_t second = 0);
	DetachedBucket FinishDestruction(BucketHandle bucket);

	idx_t ReservedClients() const;
	bool IsEmpty() const;

private:
	void RemoveAdmissionWaiter(AdmissionWaiter &waiter);
	ClientBucketMap::iterator FindBucket(const ClientKey &key, const std::string &origin,
	                                     const HTTPTransportConfig &transport_config);
	ClientBucketMap::node_type ExtractBucket(ClientBucket &bucket);
	std::unique_ptr<HTTPClient> TakeIdleClient(ClientBucket &bucket);
	void AddNonEmptyBucket(ClientBucket &bucket);
	void RemoveNonEmptyBucket(ClientBucket &bucket);
	static bool MatchesFilter(const ClientKey &key, IdleFilter filter, idx_t first, uint64_t second);

private:
	idx_t capacity = 0;
	//! Includes creating, leased, destroying, and idle clients.
	idx_t reserved_clients = 0;
	ClientBucketMap client_buckets;
	//! Nonempty buckets permit constant-time arbitrary eviction.
	std::vector<optional_ptr<ClientBucket>> non_empty_buckets;
	std::deque<optional_ptr<AdmissionWaiter>> admission_waiters;
	bool closed = false;
	uint64_t reservations = 0;
};

} // namespace duckdb
