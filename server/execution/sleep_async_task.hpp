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

#include <chrono>
#include <thread>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/async_result.hpp"

namespace duckdb {

class SleepAsyncTask : public AsyncTask {
 public:
  explicit SleepAsyncTask(idx_t sleep_for) : sleep_for(sleep_for) {}
  void Execute() override {
    std::this_thread::sleep_for(std::chrono::milliseconds(sleep_for));
  }
  const idx_t sleep_for;
};

class ThrowAsyncTask : public AsyncTask {
 public:
  explicit ThrowAsyncTask(idx_t sleep_for) : sleep_for(sleep_for) {}
  void Execute() override {
    std::this_thread::sleep_for(std::chrono::milliseconds(sleep_for));
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ThrowAsyncTask: Test error handling when throwing mid-task"));
  }
  const idx_t sleep_for;
};

}  // namespace duckdb
