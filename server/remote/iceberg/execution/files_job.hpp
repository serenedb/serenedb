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
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/source.hpp"
#include "server/remote/write_files.hpp"

namespace sdb::remote {

class IcebergFilesJob {
 public:
  virtual ~IcebergFilesJob() = default;

  virtual std::string_view Name() const noexcept = 0;
  virtual duckdb::InsertionOrderPreservingMap<std::string> Shown() const = 0;
  virtual std::unique_ptr<catalog::FileLayout> Layout(
    duckdb::ClientContext& context) const = 0;
  virtual void Start(duckdb::ClientContext&) const {}
  virtual std::unique_ptr<catalog::RemoteSink> Open(
    duckdb::ClientContext& context) const = 0;
  virtual std::vector<int64_t> Answer(uint64_t done) const {
    return {static_cast<int64_t>(done)};
  }
};

std::unique_ptr<duckdb::LogicalOperator> PlanIcebergFiles(
  duckdb::TableIndex index, std::shared_ptr<const IcebergFilesJob> job);
std::unique_ptr<duckdb::LogicalOperator> PlanIcebergFiles(
  duckdb::ClientContext& context, duckdb::TableIndex index,
  std::shared_ptr<const IcebergFilesJob> job, duckdb::BoundStatement rows,
  const duckdb::IcebergTableSchema& schema);

}  // namespace sdb::remote
