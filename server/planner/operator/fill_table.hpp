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
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/create.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct NewRemoteTable {
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const SQLStatement> statement;
  std::vector<std::string> path;
};

class LogicalFillTable final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_FILL_TABLE;

  using Table = std::variant<sdb::catalog::NewObject, NewRemoteTable>;

  LogicalFillTable(Table table,
                   std::shared_ptr<const sdb::catalog::RunScope> scope,
                   std::unique_ptr<LogicalOperator> rows)
    : LogicalOperator{TYPE}, table{std::move(table)}, scope{std::move(scope)} {
    children.push_back(std::move(rows));
  }

  std::string GetName() const final { return "CREATE_TABLE_AS"; }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }

  Table table;
  std::shared_ptr<const sdb::catalog::RunScope> scope;

 private:
  void ResolveTypes() final { types.emplace_back(LogicalType::BIGINT); }
};

}  // namespace duckdb
