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

#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class TaskErrorManager {
 public:
  void PushError(irs::pg::SqlErrorData error) {
    absl::MutexLock elock(error_lock);
    if (!first.errcode) {
      first = std::move(error);
      has_error = true;
    }
  }

  irs::pg::SqlErrorData GetError() {
    absl::MutexLock elock(error_lock);
    SDB_ASSERT(first.errcode);
    return first;
  }

  bool HasError() { return has_error; }

  [[noreturn]] void ThrowException() {
    irs::ThrowSqlError(new irs::pg::SqlErrorData{GetError()});
  }

  void Reset() {
    absl::MutexLock elock(error_lock);
    first = {};
    has_error = false;
  }

 private:
  absl::Mutex error_lock;
  irs::pg::SqlErrorData first ABSL_GUARDED_BY(error_lock);
  std::atomic<bool> has_error{false};
};

}  // namespace duckdb
