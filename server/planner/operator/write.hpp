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
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/scope.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/row_id_handling.hpp"

namespace duckdb {

class LogicalWrite : public LogicalOperator {
 public:
  idx_t EstimateCardinality(ClientContext& context) final {
    return return_chunk ? LogicalOperator::EstimateCardinality(context) : 1;
  }
  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }
  void Serialize(Serializer& serializer) const final;
  std::span<const std::unique_ptr<Expression>> PassedInputs() const {
    return std::span{expressions}.last(passed.size());
  }
  bool ReturnOnly(std::vector<idx_t> columns);
  template<typename T>
  std::vector<T> PickReturned(std::vector<T> columns) const {
    if (returned.empty()) {
      return columns;
    }
    std::vector<T> kept;
    kept.reserve(returned.size());
    for (const auto column : returned) {
      kept.push_back(std::move(columns[column]));
    }
    return kept;
  }

  bool return_chunk = false;
  std::vector<idx_t> returned;
  std::vector<LogicalType> passed;
  RowIdHandling row_id_handling = RowIdHandling::ASSUME_UNIQUE;
  sdb::catalog::Relation relation;
  std::shared_ptr<const sdb::catalog::RunScope> scope;
  TableIndex table_index;

 protected:
  virtual bool DropInputs(const std::vector<bool>& is_returned) {
    return false;
  }

  LogicalWrite(LogicalOperatorType type, sdb::catalog::Relation relation,
               std::shared_ptr<const sdb::catalog::RunScope> scope,
               TableIndex table_index)
    : LogicalOperator{type},
      relation{std::move(relation)},
      scope{std::move(scope)},
      table_index{table_index} {}

  std::vector<LogicalType> RowTypes() const;
  std::vector<LogicalType> TypesOfReturned(std::vector<LogicalType> row) const;
  std::vector<ColumnBinding> BindingsOfReturned(idx_t row_columns) const;
};

}  // namespace duckdb
