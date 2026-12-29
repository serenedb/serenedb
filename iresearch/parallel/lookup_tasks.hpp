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

#include <functional>
#include <span>

#include "iresearch/common/enums/task_scheduler_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace duckdb {

//! The rows one task of a lookup found, appended to the lookup's output once
//! every task finished
struct LookupTaskOutput {
  DataChunk found;
  irs::ScratchVector<idx_t> found_rows;

  //! Empties `found`, making room for `count` rows of `types`
  void ResetFound(ClientContext& context, std::span<const LogicalType> types,
                  idx_t count);
  //! Appends the found rows to the output columns whose `column_map` entry is
  //! valid, and their row indexes to `survivors`, from row `w` on; returns the
  //! row after them
  idx_t AppendFound(DataChunk& output, const idx_t* column_map,
                    idx_t* survivors, idx_t w);
};

//! Calls `step(task, index)` for every index in [0, count) on `tasks` tasks,
//! each taking the next index
void RunLookupTasks(ClientContext& context, idx_t tasks, idx_t count,
                    const std::function<void(idx_t, idx_t)>& step,
                    TaskSchedulerType pool = TaskSchedulerType::REGULAR);

}  // namespace duckdb
