#include "iresearch/storage/storage_lock.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/thread_annotation/thread_annotation.hpp"

namespace duckdb {

// A phase-fair read-write lock: waiters sleep on a condition variable instead of busy-spinning.
// A registering writer drains the readers ahead of it (no new readers are admitted past it), but a reader only
// waits for writers registered before it - so neither side can starve the other.
struct StorageLockInternals : enable_shared_from_this<StorageLockInternals> {
public:
	StorageLockInternals() : read_count(0), writer_active(false), writer_tickets(0), writers_done(0) {
	}

	mutex state_lock;
	idx_t read_count;
	bool writer_active;
	//! Incremented when a writer registers (blocking acquisition) or acquires (try/upgrade)
	idx_t writer_tickets;
	//! Incremented when a writer releases
	idx_t writers_done;

public:
	unique_ptr<StorageLockKey> GetExclusiveLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		lock_guard<mutex> guard(state_lock);
		writer_tickets++;
		auto writable = [this]() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
			return !writer_active && read_count == 0;
		};
		state_lock.Await(absl::Condition(&writable));
		writer_active = true;
		return make_uniq<StorageLockKey>(shared_from_this(), StorageLockType::EXCLUSIVE);
	}

	unique_ptr<StorageLockKey> GetSharedLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		lock_guard<mutex> guard(state_lock);
		// wait for the writers registered before us (they drain and run first), but not for later ones
		auto target = writer_tickets;
		auto readable = [this, target]() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
			return !writer_active && writers_done >= target;
		};
		state_lock.Await(absl::Condition(&readable));
		read_count++;
		return make_uniq<StorageLockKey>(shared_from_this(), StorageLockType::SHARED);
	}

	unique_ptr<StorageLockKey> TryGetExclusiveLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		lock_guard<mutex> guard(state_lock);
		if (writer_active || read_count != 0) {
			return nullptr;
		}
		writer_tickets++;
		writer_active = true;
		return make_uniq<StorageLockKey>(shared_from_this(), StorageLockType::EXCLUSIVE);
	}

	unique_ptr<StorageLockKey> TryUpgradeCheckpointLock(StorageLockKey &lock) DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		if (lock.GetType() != StorageLockType::SHARED) {
			throw InternalException("StorageLock::TryUpgradeLock called on an exclusive lock");
		}
		lock_guard<mutex> guard(state_lock);
		if (writer_active || read_count != 1) {
			// other shared locks (or a writer) are active: failed to upgrade
			D_ASSERT(read_count != 0);
			return nullptr;
		}
		// we are the only reader: grant the exclusive lock alongside the held shared lock (read_count stays 1)
		writer_tickets++;
		writer_active = true;
		return make_uniq<StorageLockKey>(shared_from_this(), StorageLockType::EXCLUSIVE);
	}

	void ReleaseExclusiveLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		lock_guard<mutex> guard(state_lock);
		writer_active = false;
		writers_done++;
	}
	void ReleaseSharedLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		lock_guard<mutex> guard(state_lock);
		read_count--;
	}
};

StorageLockKey::StorageLockKey(shared_ptr<StorageLockInternals> internals_p, StorageLockType type)
    : internals(std::move(internals_p)), type(type) {
}

StorageLockKey::~StorageLockKey() {
	if (type == StorageLockType::EXCLUSIVE) {
		internals->ReleaseExclusiveLock();
	} else {
		D_ASSERT(type == StorageLockType::SHARED);
		internals->ReleaseSharedLock();
	}
}

StorageLock::StorageLock() : internals(make_shared_ptr<StorageLockInternals>()) {
}
StorageLock::~StorageLock() {
}

unique_ptr<StorageLockKey> StorageLock::GetExclusiveLock() {
	return internals->GetExclusiveLock();
}

unique_ptr<StorageLockKey> StorageLock::TryGetExclusiveLock() {
	return internals->TryGetExclusiveLock();
}

unique_ptr<StorageLockKey> StorageLock::GetSharedLock() {
	return internals->GetSharedLock();
}

unique_ptr<StorageLockKey> StorageLock::TryUpgradeCheckpointLock(StorageLockKey &lock) {
	return internals->TryUpgradeCheckpointLock(lock);
}

} // namespace duckdb
