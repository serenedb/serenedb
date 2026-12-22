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

#include "connector/functions/stack_trace.h"

#include <chrono>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/settings.hpp>
#include <tuple>
#include <utility>
#include <vector>

#include "query/config.h"
#include "server/utils/stack_trace.h"

namespace sdb::connector {
namespace {

constexpr auto kSymbols = [] {
  return duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
};

constexpr std::tuple kStackColumns{
  duckdb::Col{"tid", &ThreadStack::tid},
  duckdb::Col{"thread_name", &ThreadStack::name},
  duckdb::Col{"frames", &ThreadStack::frames},
  duckdb::Col{"symbols", [](auto&) { return duckdb::Value{}; }, kSymbols},
};

duckdb::ListedRows<ThreadStack> ListStacks(duckdb::ClientContext& context,
                                           duckdb::TableFunctionInitInput&) {
  std::vector<ThreadStack> stacks;
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    stacks =
      CollectStacks(context, std::chrono::milliseconds{irs::GetIntSetting(
                               context, "sdb_stack_trace_timeout")});
  }
  context.InterruptCheck();
  return stacks;
}

}  // namespace

void RegisterStackTraceFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  auto function =
    duckdb::ListingFunction<kStackColumns, ListStacks>("sdb_stack_trace");
  function.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(function));
}

}  // namespace sdb::connector
