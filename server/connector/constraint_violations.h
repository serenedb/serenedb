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
#include <iresearch/parser/constraint.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_transaction.hpp>
#include <memory>
#include <span>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

// Who checks the rows: the statement, the whole table as its snapshot holds
// it, or the COMMIT, the part left unchecked, as its scans start with the
// table closed to other commits.
enum class CheckPhase : uint8_t { Statement, Commit };

// The query that looks for a row of `table` violating one of the
// `row_constraints`: it yields at most one row, the number of the first
// constraint the row violates, counted from `first_constraint_number` in the
// order given.
std::unique_ptr<duckdb::LogicalOperator> PlanViolations(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  std::span<const std::unique_ptr<duckdb::Constraint>> row_constraints,
  duckdb::idx_t first_constraint_number, CheckPhase phase);

// Gives `commit` the plan that checks the rows other transactions committed
// since the constraints this one added were checked; the commit fails with
// the first violation it finds.
void AttachCommitChecks(duckdb::Binder& binder,
                        duckdb::LogicalTransaction& commit);

}  // namespace sdb::connector
