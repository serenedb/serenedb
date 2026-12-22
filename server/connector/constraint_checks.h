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

#include <iresearch/parser/constraint.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_transaction.hpp>
#include <memory>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

std::unique_ptr<duckdb::LogicalOperator> PlanConstraintCheck(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  std::unique_ptr<duckdb::Constraint> constraint);

void AttachCommitChecks(duckdb::Binder& binder,
                        duckdb::LogicalTransaction& commit);

}  // namespace sdb::connector
