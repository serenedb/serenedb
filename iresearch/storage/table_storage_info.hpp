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

#include <string>
#include <vector>

#include "iresearch/common/types/value.hpp"
#include "iresearch/storage/storage_info.hpp"

namespace duckdb {

struct ColumnSegmentInfo {
  bool has_updates = false;
  bool persistent = false;
  idx_t row_group_index = 0;
  idx_t column_id = 0;
  std::string column_path;
  idx_t segment_idx = 0;
  std::string segment_type;
  idx_t segment_start = 0;
  idx_t segment_count = 0;
  idx_t segment_size = 0;
  std::string compression_type;
  Value segment_stats;
  block_id_t block_id = 0;
  std::vector<block_id_t> additional_blocks;
  idx_t block_offset = 0;
  std::string segment_info;
};

}  // namespace duckdb
