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

#include <memory>

#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/planning_reads.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

struct PlannedAhead {
  std::shared_ptr<const PreparedStatementData> statement;
  std::shared_ptr<PlanningReads> reads;
  std::shared_ptr<Binder> binder;
  std::unique_ptr<LogicalOperator> plan;
  idx_t bytes_read = 0;
  idx_t read_operations = 0;
  idx_t read_time_us = 0;
};

}  // namespace duckdb
