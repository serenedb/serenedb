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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/table_index.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/operator/operator.hpp"

namespace sdb::remote {

class IcebergFilesJob;

}  // namespace sdb::remote
namespace duckdb {

class LogicalIcebergFiles final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_ICEBERG_FILES;

  LogicalIcebergFiles(TableIndex table_index,
                      std::shared_ptr<const sdb::remote::IcebergFilesJob> job)
    : LogicalOperator{TYPE}, table_index{table_index}, job{std::move(job)} {}

  std::string GetName() const final;
  std::vector<ColumnBinding> GetColumnBindings() final;
  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }
  bool SupportSerialization() const final { return false; }

  TableIndex table_index;
  std::shared_ptr<const sdb::remote::IcebergFilesJob> job;

 private:
  void ResolveTypes() final;
};

}  // namespace duckdb
