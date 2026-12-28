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

#include <functional>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class AsyncTask {
 public:
  virtual ~AsyncTask() = default;
  virtual void Execute() = 0;
  //! The number of bytes this task reads, when known (used to budget I/O
  //! scheduled ahead by the read-ahead)
  virtual idx_t GetIOSize() const { return 0; }
};

//! Runs an arbitrary callback as an async task
class CallbackAsyncTask : public AsyncTask {
 public:
  explicit CallbackAsyncTask(std::function<void()> callback_p,
                             idx_t io_size_p = 0)
    : callback(std::move(callback_p)), io_size(io_size_p) {}

  void Execute() override { callback(); }

  idx_t GetIOSize() const override { return io_size; }

 private:
  std::function<void()> callback;
  //! The number of bytes the callback reads, when known
  idx_t io_size;
};

}  // namespace duckdb
