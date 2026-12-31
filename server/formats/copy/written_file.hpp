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
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct CopyFunctionColumnStatistics {
  std::vector<Identifier> path;
  Value min;
  Value max;
  idx_t num_values = 0;
  idx_t null_count = 0;
  std::optional<idx_t> nan_count;
  std::optional<idx_t> column_size_bytes;
  LogicalType variant_type;
  std::optional<GeometryStatsData> geo_stats;
  bool min_is_exact = true;
  bool max_is_exact = true;
};

struct CopyFunctionFileStatistics {
  idx_t row_count = 0;
  idx_t file_size_bytes = 0;
  Value footer_size_bytes;
  InsertionOrderPreservingMap<Value> extra_info;
  std::vector<CopyFunctionColumnStatistics> column_statistics;
};

struct CopyToFileInfo {
  explicit CopyToFileInfo(std::string file_path_p)
    : file_path(std::move(file_path_p)) {}

  std::string file_path;
  std::unique_ptr<CopyFunctionFileStatistics> file_stats;
  std::vector<Value> partition_values;
};

}  // namespace duckdb
