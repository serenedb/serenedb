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

#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <memory>

#include "catalog/object.hpp"
#include "catalog/relation.hpp"
#include "catalog/source.hpp"
#include "connector/relation_plan.hpp"

namespace sdb::catalog {

connector::RelationScan ScanRemote(duckdb::ClientContext& context,
                                   const RemoteRelation& relation,
                                   const duckdb::BoundAtClause* at);
duckdb::PhysicalOperator& WriteRemote(duckdb::ClientContext& context,
                                      duckdb::PhysicalPlanGenerator& planner,
                                      const RemoteRelation& relation,
                                      duckdb::LogicalOperator& write,
                                      duckdb::PhysicalOperator& child);
duckdb::PhysicalOperator& CreateRemote(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  const Object& server, std::shared_ptr<const duckdb::SQLStatement> create,
  RemotePath target, duckdb::PhysicalOperator& child);
bool SendsConflict(const RemoteRelation& relation,
                   const duckdb::OnConflictInfo& conflict);

}  // namespace sdb::catalog
