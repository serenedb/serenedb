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
#include <vector>

#include "catalog/relation.hpp"
#include "catalog/scope.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalWrite : public LogicalOperator {
 public:
  idx_t EstimateCardinality(ClientContext& context) final;
  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }
  std::string GetName() const final;
  void Serialize(Serializer& serializer) const final;
  std::vector<ColumnIndex> RowColumns() const;

  sdb::catalog::Relation relation;
  std::shared_ptr<const sdb::catalog::RunScope> scope;
  TableIndex table_index;
  bool return_chunk = false;

 protected:
  LogicalWrite(LogicalOperatorType type, sdb::catalog::Relation relation,
               std::shared_ptr<const sdb::catalog::RunScope> scope,
               TableIndex table_index)
    : LogicalOperator{type},
      relation{std::move(relation)},
      scope{std::move(scope)},
      table_index{table_index} {}

  const LogicalType& ColumnType(column_t column) const;
  std::vector<LogicalType> RowTypes() const;
};

}  // namespace duckdb
