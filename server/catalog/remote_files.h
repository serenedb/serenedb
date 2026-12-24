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

#include <iresearch/common/identifier.hpp>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/function/copy_function.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/expression.hpp>
#include <memory>
#include <string>
#include <vector>

namespace sdb::catalog {

struct FileLayout {
  std::string directory;
  std::string extension;
  duckdb::CopyFunction function;
  std::unique_ptr<duckdb::FunctionData> bind_data;
  std::vector<duckdb::Identifier> names;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::unique_ptr<duckdb::Expression>> projection;
  std::vector<duckdb::idx_t> partition_columns;
  std::vector<duckdb::BoundOrderByNode> order;
  duckdb::optional_idx file_bytes;
  duckdb::optional_idx group_rows;
  duckdb::optional_idx group_bytes;
  bool writes_partition_columns = true;
  bool partition_directories = true;
};

}  // namespace sdb::catalog
