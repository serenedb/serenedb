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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class ClientContext;
class GlobalSourceState;
class ThreadContext;
class Pipeline;

class BoundKeeper {
 public:
  virtual void Tighten() = 0;

 protected:
  ~BoundKeeper() = default;
};

class ExecutionContext {
 public:
  ExecutionContext(ClientContext& client_p, ThreadContext& thread_p,
                   optional_ptr<Pipeline> pipeline_p)
    : client(client_p), thread(thread_p), pipeline(pipeline_p) {}

  //! The client-global context; caution needs to be taken when used in parallel
  //! situations
  ClientContext& client;
  //! The thread-local context for this execution
  ThreadContext& thread;
  //! Reference to the pipeline for this execution, can be used for example by
  //! operators determine caching strategy
  optional_ptr<Pipeline> pipeline;
  optional_ptr<GlobalSourceState> source_state;
  optional_ptr<BoundKeeper> bound_keeper;
};

}  // namespace duckdb
