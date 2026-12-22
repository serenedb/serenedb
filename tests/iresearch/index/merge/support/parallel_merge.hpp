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
#include <cstdint>
#include <iresearch/index/merge/key_merge.hpp>
#include <iresearch/index/merge/merge_item.hpp>
#include <iresearch/index/merge/merge_memory.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/merge_progress.hpp>
#include <iresearch/main/connection.hpp>

namespace tests::merge {

class MergeSession {
 public:
  explicit MergeSession(size_t threads);

  duckdb::ClientContext& Context() const noexcept {
    return *_connection.context;
  }

 private:
  duckdb::Connection _connection;
};

class ShuffledUnits {
 public:
  explicit ShuffledUnits(bool shuffled = true);
  ~ShuffledUnits();

  ShuffledUnits(const ShuffledUnits&) = delete;
  ShuffledUnits& operator=(const ShuffledUnits&) = delete;

 private:
  bool _armed;
};

bool AnyUnitFits(size_t unit) noexcept;

bool Fits(const irs::MergeMemory& memory, uint64_t bytes) noexcept;

bool RunSteps(irs::MergeItem& item, const irs::MergeProgress& progress);

bool RunSetup(irs::MergePlan& plan, size_t threads);

bool RunUnit(irs::MergePlan& plan, size_t unit);

[[nodiscard]] bool ExecuteMerge(duckdb::ClientContext& context,
                                irs::MergePlan& plan);

[[nodiscard]] bool ExecuteMerge(irs::MergePlan& plan);

bool RunPrep(irs::MergePlan& plan);

bool PreparePlan(irs::MergePlan& plan, size_t threads);

irs::Workers MergeWorkers(size_t threads);

bool ExecutePlan(irs::MergePlan& plan);

bool OrderKeys(
  irs::KeyOrder& order, size_t partitions,
  const irs::MergeProgress& progress = [] { return true; });

}  // namespace tests::merge
