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

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/typedefs.hpp"

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <vector>

namespace duckdb {

class SharedSteps {
public:
	explicit SharedSteps(const idx_t count) : steps(count) {
	}

	template <class OP>
	void Run(const idx_t step_idx, const idx_t units, OP &&operation) {
		auto &step = steps[step_idx];
		idx_t finished = 0;
		try {
			for (idx_t unit; (unit = step.started.fetch_add(1, std::memory_order_relaxed)) < units; ++finished) {
				SDB_IF_FAILURE("shared_step_fails") {
					throw IOException("intentional debug error");
				}
				operation(unit);
			}
		} catch (std::exception &ex) {
			const absl::MutexLock guard(lock);
			error = ErrorData(ex);
			step.is_over = true;
			throw;
		}

		{
			const absl::MutexLock guard(lock);
			step.finished += finished;
			step.is_over = step.is_over || step.finished >= units;
		}
		const absl::ReaderMutexLock guard(lock, absl::Condition(&step.is_over));
		if (error.HasError()) {
			error.Throw();
		}
	}

private:
	struct Step {
		std::atomic<idx_t> started {0};
		idx_t finished = 0;
		bool is_over = false;
	};

	absl::Mutex lock;
	std::vector<Step> steps;
	ErrorData error ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
