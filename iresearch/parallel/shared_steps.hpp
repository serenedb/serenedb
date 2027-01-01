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
#include <atomic>
#include <exception>
#include <vector>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/sync/relax.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class SharedSteps {
 public:
  explicit SharedSteps(const idx_t count) : steps(count) {}

  template<typename OP>
  void Run(const idx_t step_idx, const idx_t units, OP&& operation) {
    auto& step = steps[step_idx];
    RunOpenUnits(step, units, operation);
    if (!SpinsUntilOver(step)) {
      const absl::ReaderMutexLock guard(lock, absl::Condition(&IsOver, &step));
    }
    ThrowIfFailed();
  }

  template<typename OP>
  void RunRows(const idx_t step_idx, const idx_t count, const idx_t unit_rows,
               OP&& operation) {
    Run(step_idx, irs::math::DivCeil64(count, unit_rows),
        [&](const idx_t unit) {
          const auto begin = unit * unit_rows;
          operation(begin, std::min(begin + unit_rows, count));
        });
  }

  template<typename OP>
  bool Help(const idx_t step_idx, const idx_t units, OP&& operation) {
    auto& step = steps[step_idx];
    RunOpenUnits(step, units, operation);
    const auto is_over = IsOver(&step);
    ThrowIfFailed();
    return is_over;
  }

 private:
  struct Step {
    std::atomic<idx_t> started{0};
    std::atomic<idx_t> finished{0};
    std::atomic<bool> is_over{false};
  };

  template<typename OP>
  void RunOpenUnits(Step& step, const idx_t units, OP&& operation) {
    idx_t finished = 0;
    try {
      for (idx_t unit; (unit = step.started.fetch_add(
                          1, std::memory_order_relaxed)) < units;
           ++finished) {
        SDB_IF_FAILURE("shared_step_fails") {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                          ERR_MSG("intentional debug error"));
        }
        operation(unit);
      }
    } catch (...) {
      const absl::MutexLock guard(lock);
      error = std::current_exception();
      has_failed.store(true, std::memory_order_relaxed);
      step.is_over.store(true, std::memory_order_release);
      throw;
    }

    const auto is_last = [&] {
      return step.finished.fetch_add(finished, std::memory_order_acq_rel) +
               finished >=
             units;
    };
    if ((finished != 0 || units == 0) && is_last()) {
      const absl::MutexLock guard(lock);
      step.is_over.store(true, std::memory_order_release);
    }
  }

  void ThrowIfFailed() {
    if (has_failed.load(std::memory_order_relaxed)) {
      const absl::MutexLock guard(lock);
      std::rethrow_exception(error);
    }
  }

  static bool IsOver(const Step* step) {
    return step->is_over.load(std::memory_order_acquire);
  }

  static bool SpinsUntilOver(const Step& step) {
    static constexpr idx_t MOST_SPINS = 256;
    for (idx_t spin = 0; spin < MOST_SPINS; ++spin) {
      if (IsOver(&step)) {
        return true;
      }
      irs::Relax();
    }
    return false;
  }

  absl::Mutex lock;
  std::vector<Step> steps;
  std::atomic<bool> has_failed{false};
  std::exception_ptr error ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
