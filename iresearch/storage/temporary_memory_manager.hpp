//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/temporary_memory_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/reference_map.hpp"
#include <absl/base/thread_annotations.h>
#include "iresearch/storage/storage_info.hpp"

namespace duckdb {

class BufferManager;
class ClientContext;
class TemporaryMemoryManager;

//! State of the temporary memory to be managed concurrently with other states
//! As long as this is within scope, it is active
class TemporaryMemoryState {
	friend class TemporaryMemoryManager;

private:
	TemporaryMemoryState(TemporaryMemoryManager &temporary_memory_manager, const BufferManager &buffer_manager,
	                     idx_t num_threads, idx_t num_connections, bool force_external);

public:
	~TemporaryMemoryState();

public:
	//! Set the remaining size needed for this state (NOTE: does not update the reservation!)
	void SetRemainingSize(idx_t new_remaining_size);
	//! Set the remaining size needed for this state and update the reservation
	void SetRemainingSizeAndUpdateReservation(idx_t new_remaining_size);
	//! Set the remaining size to 0 (NOTE: updates the reservation to 0 as well)
	void SetZero();
	//! Get the remaining size that was set for this state
	idx_t GetRemainingSize() const;
	//! Set the minimum reservation for this state
	void SetMinimumReservation(idx_t new_minimum_reservation);
	//! Get the minimum reservation for this state
	idx_t GetMinimumReservation() const;
	//! Updates the reservation based on current remaining size
	void UpdateReservation();
	//! Get the reservation of this state
	idx_t GetReservation() const;
	//! Set the materialization penalty for this state
	void SetMaterializationPenalty(idx_t new_materialization_penalty);
	//! Get the materialization penalty for this state
	idx_t GetMaterializationPenalty() const;

private:
	//! The TemporaryMemoryManager that owns this state
	TemporaryMemoryManager &temporary_memory_manager;
	//! The buffer manager of the query, whose limits bound the reservation
	const BufferManager &buffer_manager;
	//! Number of threads of the query
	const idx_t num_threads;
	//! Number of active connections when the state was registered
	const idx_t num_connections;
	//! Whether the query is made to process externally, for tests
	const bool force_external;

	//! The remaining size needed if it could fit fully in memory
	std::atomic<idx_t> remaining_size;
	//! The minimum reservation for this state
	std::atomic<idx_t> minimum_reservation;
	//! How much memory this operator has reserved
	std::atomic<idx_t> reservation;
	//! The weight used for determining the reservation for this state
	std::atomic<idx_t> materialization_penalty;
};

//! TemporaryMemoryManager is a one-of class owned by the buffer pool that tries to dynamically assign memory
//! to concurrent states, such that their combined memory usage does not exceed the limit
class TemporaryMemoryManager {
	//! TemporaryMemoryState is a friend class so it can access the private methods of this class,
	//! but it should not access the private fields!
	friend class TemporaryMemoryState;

public:
	TemporaryMemoryManager();

private:
	//! TemporaryMemoryState is initialized with a minimum reservation guarantee, which is the minimum of
	//! MINIMUM_RESERVATION_PER_STATE_PER_THREAD and MINIMUM_RESERVATION_MEMORY_LIMIT_DIVISOR.

	//! 512 blocks per state per thread, which is 0.125GB per thread for DEFAULT_BLOCK_ALLOC_SIZE.
	static constexpr idx_t MINIMUM_RESERVATION_PER_STATE_PER_THREAD = 512ULL * DEFAULT_BLOCK_ALLOC_SIZE;
	//! 1/16th of the available main memory.
	static constexpr idx_t MINIMUM_RESERVATION_MEMORY_LIMIT_DIVISOR = 16ULL;

	//! The maximum ratio of the memory limit that we reserve using the TemporaryMemoryManager
	static constexpr double MAXIMUM_MEMORY_LIMIT_RATIO = 0.9;
	//! The maximum ratio of the remaining memory that we reserve per TemporaryMemoryState
	static constexpr double MAXIMUM_FREE_MEMORY_RATIO = 0.9;
	//! Or, we leave room for between this many minimum reservations (if it is less than MAXIMUM_FREE_MEMORY_RATIO)
	static constexpr idx_t MINIMUM_REMAINING_STATE_RESERVATIONS = 8ULL;
	static constexpr idx_t MAXIMUM_REMAINING_STATE_RESERVATIONS = 32ULL;
	static constexpr idx_t MAXIMUM_REMAINING_SIZE = 1ULL << 44ULL;

public:
	//! Get the TemporaryMemoryManager
	static TemporaryMemoryManager &Get(ClientContext &context);
	//! Register a TemporaryMemoryState
	std::unique_ptr<TemporaryMemoryState> Register(const BufferManager &buffer_manager, idx_t num_threads,
	                                               idx_t num_connections, bool force_external);
	std::unique_ptr<TemporaryMemoryState> Register(ClientContext &context);

private:
	//! Get the default minimum reservation of a query with this many threads
	idx_t DefaultMinimumReservation(idx_t num_threads) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Cap a reservation by the current memory limit managed by TMM
	idx_t CapReservation(idx_t reservation) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Get the effective minimum reservation for a state after applying TMM limits
	idx_t MinimumReservation(const TemporaryMemoryState &temporary_memory_state) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Unregister a TemporaryMemoryState (called by the destructor of TemporaryMemoryState)
	void Unregister(TemporaryMemoryState &temporary_memory_state);
	//! Update memory_limit (must hold the lock)
	void UpdateMemoryLimit(const BufferManager &buffer_manager) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Update the TemporaryMemoryState to the new remaining size, and updates the reservation (must hold the lock)
	void UpdateState(TemporaryMemoryState &temporary_memory_state) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Set the remaining size of a TemporaryMemoryState (must hold the lock)
	void SetRemainingSize(TemporaryMemoryState &temporary_memory_state, idx_t new_remaining_size) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Set the reservation of a TemporaryMemoryState (must hold the lock)
	void SetReservation(TemporaryMemoryState &temporary_memory_state, idx_t new_reservation) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Computes optimal reservation of a TemporaryMemoryState based on a cost function
	idx_t ComputeReservation(const TemporaryMemoryState &temporary_memory_state) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Compute initial reservation for use in ComputeReservation
	idx_t ComputeInitialReservation(const TemporaryMemoryState &temporary_memory_state) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! Verify internal counts (must hold the lock)
	void Verify() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

private:
	//! Lock because TemporaryMemoryManager is used concurrently
	absl::Mutex lock;

	//! Memory limit of the buffer pool
	idx_t memory_limit ABSL_GUARDED_BY(lock) = DConstants::INVALID_INDEX;

	//! Currently active states
	reference_set_t<TemporaryMemoryState> active_states ABSL_GUARDED_BY(lock);
	//! The sum of reservations of all active states
	idx_t reservation ABSL_GUARDED_BY(lock);
	//! The sum of the remaining size of all active states
	idx_t remaining_size ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
