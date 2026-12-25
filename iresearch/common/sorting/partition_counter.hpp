////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cmath>
#include <deque>

#include "iresearch/common/types/vector.hpp"
#include "iresearch/utils/distinct_sketch.hpp"

namespace duckdb {

class PartitionCounter {
public:
	void Update(const Vector &hashes) {
		absl::MutexLock guard(lock);
		irs::distinct::Insert(partitions, hashes);
		rows += hashes.size();
	}

	void AddTo(irs::distinct::Sketch &total_partitions, idx_t &total_rows) const {
		absl::MutexLock guard(lock);
		irs::distinct::Merge(total_partitions, partitions);
		total_rows += rows;
	}

private:
	mutable absl::Mutex lock;
	irs::distinct::Sketch partitions ABSL_GUARDED_BY(lock) {};
	idx_t rows ABSL_GUARDED_BY(lock) = 0;
};

class PartitionCounters {
public:
	PartitionCounter &AddThread() {
		absl::MutexLock guard(lock);
		return threads.emplace_back();
	}

	idx_t RowsPerPartition() const {
		irs::distinct::Sketch partitions {};
		idx_t rows = 0;
		absl::MutexLock guard(lock);
		for (const auto &thread : threads) {
			thread.AddTo(partitions, rows);
		}
		return rows / std::max<idx_t>(static_cast<idx_t>(std::llround(irs::distinct::Estimate(partitions))), 1);
	}

private:
	mutable absl::Mutex lock;
	std::deque<PartitionCounter> threads ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
