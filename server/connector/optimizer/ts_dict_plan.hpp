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

#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <memory>

#include "connector/optimizer/plan_index.h"

namespace sdb::optimizer {

void PushdownTsDictAggregates(
  duckdb::unique_ptr<duckdb::LogicalOperator>& plan,
  duckdb::optional_ptr<duckdb::LogicalOperator> parent,
  duckdb::LogicalOperator& root, PlanIndex& index, duckdb::Binder& binder,
  duckdb::ClientContext& context);

void CollapseTsDictUnnest(duckdb::unique_ptr<duckdb::LogicalOperator>& plan,
                          duckdb::optional_ptr<duckdb::LogicalOperator> parent,
                          const duckdb::LogicalOperator& root,
                          PlanIndex& index);

void LimitTsDictEnumerations(duckdb::LogicalOperator& plan);

void PushTsDictColumnFilters(duckdb::unique_ptr<duckdb::LogicalOperator>& op);

void ClaimTsDictFilter(
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>& filters,
  PlannedScan& scan, duckdb::ClientContext& context);

}  // namespace sdb::optimizer
