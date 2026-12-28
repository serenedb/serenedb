////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/main/query_profiler.hpp"

namespace duckdb {

class ClientContext;
class Logger;

//! The ThreadContext holds thread-local info for parallel usage
class ThreadContext {
 public:
  explicit ThreadContext(ClientContext& context);
  ~ThreadContext();

  //! The operator profiler for the individual thread context
  OperatorProfiler profiler;
  std::shared_ptr<Logger> logger;
};

}  // namespace duckdb
