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

#include "iresearch/common/enums/row_id_handling.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/planner/operator/logical_write.hpp"

namespace duckdb {

class LogicalUpdate final : public LogicalWrite {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_UPDATE;

  LogicalUpdate(sdb::catalog::Relation relation,
                std::shared_ptr<const sdb::catalog::RunScope> scope)
    : LogicalWrite{TYPE, std::move(relation), std::move(scope), TableIndex{}} {}

  std::vector<ColumnBinding> GetColumnBindings() final;

  bool capture_old_rows = false;
  bool update_is_del_and_insert = false;
  RowIdHandling row_id_handling = RowIdHandling::ASSUME_UNIQUE;
  std::vector<PhysicalIndex> columns;
  idx_t update_column_count = 0;
  std::vector<idx_t> old_row_columns;

 protected:
  void ResolveTypes() final;
};

}  // namespace duckdb
