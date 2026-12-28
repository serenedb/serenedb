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

#include "server/execution/thread_context.hpp"

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

ThreadContext::ThreadContext(ClientContext& context)
  : profiler{context},
    logger{irs::Runtime::Get().Logs().CreateLogger({
      .scope = LogContextScope::THREAD,
      .thread_id = TaskScheduler::GetEstimatedCPUId(),
      .connection_id = sdb::ConnectionContext::Get(context).Session().Number(),
      .transaction_id =
        sdb::ConnectionContext::Get(context).Session().HasTransaction()
          ? optional_idx{sdb::ConnectionContext::Get(context)
                           .Transaction()
                           .Id()}
          : optional_idx{},
      .query_id = sdb::ConnectionContext::Get(context).CurrentQueryNumber() != 0
                    ? optional_idx{sdb::ConnectionContext::Get(context)
                                     .CurrentQueryNumber()}
                    : optional_idx{},
    })} {}

ThreadContext::~ThreadContext() = default;

}  // namespace duckdb
