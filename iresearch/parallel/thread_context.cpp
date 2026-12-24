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

#include "iresearch/parallel/thread_context.hpp"

#include "catalog/session.h"
#include "catalog/transaction.h"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"

namespace duckdb {

ThreadContext::ThreadContext(ClientContext& context) : profiler{context} {
  LoggingContext logging{LogContextScope::THREAD};
  logging.connection_id = context.GetConnectionId();
  logging.thread_id = TaskScheduler::GetEstimatedCPUId();
  if (context.Session().HasTransaction()) {
    logging.transaction_id = context.Transaction().Id();
  }
  if (const auto query = context.CurrentQueryNumber()) {
    logging.query_id = query;
  }
  logger = irs::Runtime::Get().Logs().CreateLogger(logging,
                                                   context.log_config.config);
}

ThreadContext::~ThreadContext() = default;

}  // namespace duckdb
