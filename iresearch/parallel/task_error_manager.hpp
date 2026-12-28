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

#include <absl/synchronization/mutex.h>

#include <vector>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class TaskErrorManager {
 public:
  TaskErrorManager() : has_error(false) {}

  void PushError(ErrorData error) {
    absl::MutexLock elock(error_lock);
    this->exceptions.push_back(std::move(error));
    has_error = true;
  }

  ErrorData GetError() {
    absl::MutexLock elock(error_lock);
    D_ASSERT(!exceptions.empty());

    // FIXME: Should we try to get the biggest priority error?
    // In case the first exception is a StandardException but a regular
    // Exception or a FatalException occurred Maybe we should throw the more
    // critical exception instead, as that changes behavior.
    auto& entry = exceptions[0];
    return entry;
  }

  bool HasError() { return has_error; }

  void ThrowException() {
    absl::MutexLock elock(error_lock);
    D_ASSERT(!exceptions.empty());
    auto& entry = exceptions[0];
    entry.Throw();
  }

  void Reset() {
    absl::MutexLock elock(error_lock);
    exceptions.clear();
    has_error = false;
  }

 private:
  absl::Mutex error_lock;
  //! Exceptions that occurred during the execution of the current query
  std::vector<ErrorData> exceptions;
  //! Lock-free error flag
  std::atomic<bool> has_error;
};

}  // namespace duckdb
