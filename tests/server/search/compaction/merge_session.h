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

#pragma once

#include <cstddef>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>

namespace sdb::test {

class MergeSession {
 public:
  explicit MergeSession(size_t threads)
    : _connection{irs::Runtime::Get().Db()} {
    duckdb::ClientConfig::GetConfig(*_connection.context).threads = threads;
  }

  duckdb::ClientContext& Context() const noexcept {
    return *_connection.context;
  }

 private:
  duckdb::Connection _connection;
};

[[nodiscard]] inline bool ExecuteMerge(duckdb::ClientContext& context,
                                       irs::MergePlan& plan) {
  irs::MergeStatement statement{context, plan};
  return statement.Finish();
}

[[nodiscard]] inline bool ExecuteMerge(irs::MergePlan& plan) {
  const MergeSession session{plan.Threads()};
  return ExecuteMerge(session.Context(), plan);
}

}  // namespace sdb::test
