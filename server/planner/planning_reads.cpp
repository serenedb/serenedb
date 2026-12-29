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

#include "server/planner/planning_reads.hpp"

#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {
namespace {

void TakeScans(std::unique_ptr<LogicalOperator> plan,
               std::vector<std::unique_ptr<LogicalOperator>>& scans) {
  StackDepth::Check();
  if (plan->type == LogicalOperatorType::LOGICAL_GET &&
      downCast<LogicalGet>(*plan).file_scan) {
    scans.push_back(std::move(plan));
    return;
  }
  for (auto& child : plan->children) {
    TakeScans(std::move(child), scans);
  }
}

}  // namespace

void PlanningReads::Restart(std::unique_ptr<LogicalOperator> replaced) {
  next = 0;
  if (replaced) {
    TakeScans(std::move(replaced), scans);
  }
}

}  // namespace duckdb
