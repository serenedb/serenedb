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
#include <utility>
#include <vector>

#include "iresearch/common/index_vector.hpp"
#include "iresearch/parser/parsed_data/write_info.hpp"
#include "iresearch/planner/operator/logical_write.hpp"
#include "search/conflict_target.hpp"

namespace duckdb {

class LogicalInsert final : public LogicalWrite {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_INSERT;

  LogicalInsert(sdb::catalog::Relation relation,
                std::shared_ptr<const sdb::catalog::RunScope> scope,
                TableIndex table_index)
    : LogicalWrite{TYPE, std::move(relation), std::move(scope), table_index} {}

  std::vector<ColumnBinding> GetColumnBindings() final;

  OnConflictAction action_type = OnConflictAction::THROW;
  bool replace_in_place = false;
  sdb::search::ConflictTarget conflict_target;
  std::vector<PhysicalIndex> set_columns;
  std::vector<PhysicalIndex> columns;
  std::vector<column_t> returning_virtual_columns;
  std::shared_ptr<const OnConflictInfo> on_conflict;

 protected:
  void ResolveTypes() final;
};

}  // namespace duckdb
