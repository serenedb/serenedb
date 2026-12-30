////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class ClientContext;
class TemporaryMemoryManager;
class TemporaryMemoryState;

struct TemporaryMemoryLevel {
  explicit TemporaryMemoryLevel(const SharedBudget& budget) : budget(budget) {}

  const SharedBudget& budget;
  //! Memory limit of the budget
  idx_t memory_limit = DConstants::INVALID_INDEX;
  //! Currently active states
  reference_set_t<TemporaryMemoryState> active_states;
  //! The sum of reservations of all active states
  idx_t reservation = 0;
  //! The sum of the remaining size of all active states
  idx_t remaining_size = 0;
};

//! State of the temporary memory to be managed concurrently with other states
//! As long as this is within scope, it is active
class TemporaryMemoryState {
  friend class TemporaryMemoryManager;

 private:
  TemporaryMemoryState(TemporaryMemoryManager& temporary_memory_manager_p,
                       TemporaryMemoryLevel& session_p,
                       idx_t minimum_reservation_p)
    : temporary_memory_manager(temporary_memory_manager_p),
      session(session_p),
      remaining_size(0),
      minimum_reservation(minimum_reservation_p),
      reservation(0),
      materialization_penalty(1) {}

 public:
  ~TemporaryMemoryState();

 public:
  //! Set the remaining size needed for this state (NOTE: does not update the
  //! reservation!)
  void SetRemainingSize(idx_t new_remaining_size);
  //! Set the remaining size needed for this state and update the reservation
  void SetRemainingSizeAndUpdateReservation(ClientContext& context,
                                            idx_t new_remaining_size);
  bool RaiseReservation(ClientContext& context, idx_t wanted);
  //! Set the remaining size to 0 (NOTE: updates the reservation to 0 as well)
  void SetZero();
  //! Get the remaining size that was set for this state
  idx_t GetRemainingSize() const { return remaining_size; }
  //! Set the minimum reservation for this state
  void SetMinimumReservation(idx_t new_minimum_reservation) {
    minimum_reservation = new_minimum_reservation;
  }
  //! Get the minimum reservation for this state
  idx_t GetMinimumReservation() const { return minimum_reservation; }
  //! Updates the reservation based on current remaining size
  void UpdateReservation(ClientContext& context);
  //! Get the reservation of this state
  idx_t GetReservation() const { return reservation; }
  idx_t GetFairShare(ClientContext& context);
  //! Set the materialization penalty for this state
  void SetMaterializationPenalty(idx_t new_materialization_penalty);
  //! Get the materialization penalty for this state
  idx_t GetMaterializationPenalty() const { return materialization_penalty; }

 private:
  //! The TemporaryMemoryManager that owns this state
  TemporaryMemoryManager& temporary_memory_manager;
  TemporaryMemoryLevel& session;

  //! The remaining size needed if it could fit fully in memory
  std::atomic<idx_t> remaining_size;
  //! The minimum reservation for this state
  std::atomic<idx_t> minimum_reservation;
  //! How much memory this operator has reserved
  std::atomic<idx_t> reservation;
  //! The weight used for determining the reservation for this state
  std::atomic<idx_t> materialization_penalty;
};

//! TemporaryMemoryManager is a one-of class owned by the buffer pool that tries
//! to dynamically assign memory to concurrent states, such that their combined
//! memory usage does not exceed the limit
class TemporaryMemoryManager {
  //! TemporaryMemoryState is a friend class so it can access the private
  //! methods of this class, but it should not access the private fields!
  friend class TemporaryMemoryState;

 public:
  explicit TemporaryMemoryManager(const SharedBudget& root) : process(root) {}

 private:
  //! TemporaryMemoryState is initialized with a minimum reservation guarantee,
  //! which is the minimum of MINIMUM_RESERVATION_PER_STATE_PER_THREAD and
  //! MINIMUM_RESERVATION_MEMORY_LIMIT_DIVISOR.

  //! 512 blocks per state per thread, which is 0.125GB per thread for
  //! DEFAULT_BLOCK_ALLOC_SIZE.
  static constexpr idx_t MINIMUM_RESERVATION_PER_STATE_PER_THREAD =
    512ULL * DEFAULT_BLOCK_ALLOC_SIZE;
  //! 1/16th of the available main memory.
  static constexpr idx_t MINIMUM_RESERVATION_MEMORY_LIMIT_DIVISOR = 16ULL;

  //! The maximum ratio of the memory limit that we reserve using the
  //! TemporaryMemoryManager
  static constexpr double MAXIMUM_MEMORY_LIMIT_RATIO = 0.9;
  //! The maximum ratio of the remaining memory that we reserve per
  //! TemporaryMemoryState
  static constexpr double MAXIMUM_FREE_MEMORY_RATIO = 0.9;
  //! Or, we leave room for between this many minimum reservations (if it is
  //! less than MAXIMUM_FREE_MEMORY_RATIO)
  static constexpr idx_t MINIMUM_REMAINING_STATE_RESERVATIONS = 8ULL;
  static constexpr idx_t MAXIMUM_REMAINING_STATE_RESERVATIONS = 32ULL;
  static constexpr idx_t MAXIMUM_REMAINING_SIZE = 1ULL << 44ULL;

 public:
  //! Get the TemporaryMemoryManager
  static TemporaryMemoryManager& Get(ClientContext& context);
  //! Register a TemporaryMemoryState
  std::unique_ptr<TemporaryMemoryState> Register(ClientContext& context);
  idx_t GetMemoryLimit(ClientContext& context);

  std::atomic<idx_t> sessions{0};

 private:
  //! Get the default minimum reservation
  idx_t DefaultMinimumReservation(idx_t memory_limit) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Unregister a TemporaryMemoryState (called by the destructor of
  //! TemporaryMemoryState)
  void Unregister(TemporaryMemoryState& temporary_memory_state);
  //! Update memory_limit, has_temporary_directory, and num_threads (must hold
  //! the lock)
  void UpdateConfiguration(ClientContext& context)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Update the TemporaryMemoryState to the new remaining size, and updates the
  //! reservation (must hold the lock)
  void UpdateState(ClientContext& context,
                   TemporaryMemoryState& temporary_memory_state)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Set the remaining size of a TemporaryMemoryState (must hold the lock)
  void SetRemainingSize(TemporaryMemoryState& temporary_memory_state,
                        idx_t new_remaining_size)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Set the reservation of a TemporaryMemoryState (must hold the lock)
  void SetReservation(TemporaryMemoryState& temporary_memory_state,
                      idx_t new_reservation)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  idx_t MaximumReservation(const TemporaryMemoryLevel& level,
                           const TemporaryMemoryState& temporary_memory_state)
    const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  idx_t LevelReservation(const TemporaryMemoryLevel& level,
                         const TemporaryMemoryState& temporary_memory_state,
                         idx_t lower_bound) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Computes optimal reservation of a TemporaryMemoryState based on a cost
  //! function
  idx_t ComputeReservation(const TemporaryMemoryLevel& level,
                           const TemporaryMemoryState& temporary_memory_state)
    const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Verify internal counts (must hold the lock)
  static void Verify(const TemporaryMemoryLevel& level);

 private:
  //! Lock because TemporaryMemoryManager is used concurrently
  absl::Mutex lock;

  TemporaryMemoryLevel process ABSL_GUARDED_BY(lock);
  //! Whether there is a temporary directory that we can offload blocks to
  bool has_temporary_directory ABSL_GUARDED_BY(lock) = false;
  //! Number of threads
  idx_t num_threads ABSL_GUARDED_BY(lock) = DConstants::INVALID_INDEX;
  //! Max memory per query
  idx_t query_max_memory ABSL_GUARDED_BY(lock) = DConstants::INVALID_INDEX;
};

}  // namespace duckdb
