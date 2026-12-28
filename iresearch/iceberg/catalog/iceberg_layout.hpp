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

#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/core/metadata/partition/iceberg_partition_spec.hpp>
#include <iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>

#include "catalog/remote_files.hpp"

namespace sdb::remote {

bool PartitionsByColumns(const duckdb::IcebergPartitionSpec& spec,
                         const duckdb::IcebergTableSchema& schema);
std::unique_ptr<catalog::FileLayout> LayoutOf(
  duckdb::ClientContext& context, const duckdb::IcebergTableMetadata& metadata,
  bool row_ids);

}  // namespace sdb::remote
