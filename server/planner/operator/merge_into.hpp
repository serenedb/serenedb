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

#include <map>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/optional_idx.hpp"
#include "server/parser/query_node/merge_action_type.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/index_vector.hpp"
#include "server/planner/operator/write.hpp"
#include "server/storage/keys/conflict_target.hpp"

namespace duckdb {

class BoundMergeIntoAction {
 public:
  MergeActionType action_type;
  bool update_is_del_and_insert = false;
  bool on_conflict_update = false;
  idx_t update_column_count = 0;
  std::unique_ptr<Expression> condition;
  std::vector<PhysicalIndex> columns;
  TableIndex shared_index;
  std::vector<std::unique_ptr<Expression>> shared;
  std::vector<std::unique_ptr<Expression>> expressions;
};

class LogicalMergeInto final : public LogicalWrite {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_MERGE_INTO;

  LogicalMergeInto(sdb::catalog::Relation relation,
                   std::shared_ptr<const sdb::catalog::RunScope> scope,
                   TableIndex table_index)
    : LogicalWrite{TYPE, std::move(relation), std::move(scope), table_index} {}

  std::vector<ColumnBinding> GetColumnBindings() final;

  idx_t passed_start = 0;
  idx_t row_id_start = 0;
  optional_idx source_marker;
  std::vector<idx_t> delete_return_columns;
  sdb::search::ConflictTarget conflict_target;
  std::map<MergeActionCondition,
           std::vector<std::unique_ptr<BoundMergeIntoAction>>>
    actions;

 protected:
  void ResolveTypes() final;
};

}  // namespace duckdb
