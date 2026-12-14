//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/row_chain.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "absl/cleanup/cleanup.h"
#include "absl/synchronization/mutex.h"
#include "iresearch/common/array.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

template <class START, class ENTRY, idx_t ORIGINS>
class RowChain {
public:
	using Transfers = array<ENTRY, ORIGINS>;

	void Assign(idx_t slots, const START &first) {
		const absl::MutexLock guard(&lock);
		transfers.assign(slots, Transfers());
		computing.assign(slots, 0);
		starts.assign(slots + 1, START());
		starts[0] = first;
		resolved = 0;
	}

	void Computing(idx_t range, bool value) {
		const absl::MutexLock guard(&lock);
		if (value) {
			computing[range]++;
			return;
		}
		D_ASSERT(computing[range] > 0);
		computing[range]--;
	}

	template <class COMPUTE>
	void Speculate(idx_t range, COMPUTE &&compute) {
		Computing(range, true);
		absl::Cleanup stop = [&] {
			Computing(range, false);
		};
		compute();
	}

	void Publish(idx_t range, uint8_t origin, const ENTRY &entry, idx_t range_count, bool exact = false) {
		const absl::MutexLock guard(&lock);
		PublishLocked(range, origin, entry, range_count, exact);
	}

	ENTRY Entry(idx_t range, uint8_t origin) const {
		const absl::MutexLock guard(&lock);
		return transfers[range][origin];
	}

	bool Known(idx_t range, START &start) const {
		const absl::MutexLock guard(&lock);
		if (resolved < range) {
			return false;
		}
		start = starts[range];
		return true;
	}

	template <class COMPUTE>
	START StartState(idx_t range, idx_t range_count, COMPUTE &&compute) {
		while (true) {
			idx_t missing;
			START from;
			{
				const absl::MutexLock guard(&lock);
				const auto ready = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
					return resolved >= range || computing[resolved] == 0;
				};
				lock.Await(absl::Condition(&ready));
				if (resolved >= range) {
					return starts[range];
				}
				missing = resolved;
				from = starts[missing];
				computing[missing]++;
			}
			ENTRY entry;
			absl::Cleanup stop = [&] {
				const absl::MutexLock guard(&lock);
				computing[missing]--;
				PublishLocked(missing, from.Origin(), entry, range_count, true);
			};
			entry = compute(missing, from);
		}
	}

private:
	void PublishLocked(idx_t range, uint8_t origin, const ENTRY &entry, idx_t range_count, bool exact = false)
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
		auto &slot = transfers[range][origin];
		if (!slot.computed || (exact && entry.computed)) {
			slot = entry;
		}
		const idx_t known = MinValue<idx_t>(range_count, transfers.size());
		while (resolved < known) {
			const auto &current = starts[resolved];
			const auto &found = transfers[resolved][current.Origin()];
			if (!found.computed || !current.Accepts(found)) {
				break;
			}
			starts[resolved + 1] = current.Next(found);
			resolved++;
		}
	}

	mutable absl::Mutex lock;
	vector<Transfers> transfers ABSL_GUARDED_BY(lock);
	vector<uint32_t> computing ABSL_GUARDED_BY(lock);
	vector<START> starts ABSL_GUARDED_BY(lock);
	idx_t resolved ABSL_GUARDED_BY(lock) = 0;
};

} // namespace duckdb
