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

#include <cstdint>
#include <memory>
#include <string>

#include "iresearch/common/progress_bar/progress_bar.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/query_result.hpp"

namespace duckdb {

struct ActiveQueryContext {
  void SetOpenResult(BaseQueryResult& result) noexcept { open = &result; }
  bool IsOpenResult(const BaseQueryResult& result) const noexcept {
    return open == &result;
  }

  std::string query;
  uint64_t number = 0;
  std::shared_ptr<PreparedStatementData> prepared;
  std::unique_ptr<Executor> executor;
  std::unique_ptr<ProgressBar> progress_bar;
  const BaseQueryResult* open = nullptr;
  bool failure_keeps_block = false;
};

}  // namespace duckdb
