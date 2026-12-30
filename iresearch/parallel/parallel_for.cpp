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

#include "iresearch/parallel/parallel_for.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"

namespace irs {

Workers QueryWorkers(duckdb::ClientContext& context) {
  if (auto* reads = context.ReadsOfPlan()) {
    reads->elsewhere = true;
  }
  return {
    .scheduler = irs::Runtime::Get().Scheduler(),
    .account = context.GetSchedulerAccount(),
    .width = static_cast<size_t>(duckdb::TaskScheduler::QueryThreads(context)),
  };
}

Workers IoWorkers() {
  auto& scheduler = irs::Runtime::Get().Scheduler();
  const auto async = static_cast<size_t>(scheduler.NumberOfAsyncThreads());
  if (async == 0) {
    return {
      .scheduler = scheduler,
      .width = static_cast<size_t>(scheduler.NumberOfThreads()),
    };
  }
  return {
    .scheduler = scheduler,
    .queue = duckdb::TaskSchedulerType::ASYNC,
    .width = async,
  };
}

}  // namespace irs
