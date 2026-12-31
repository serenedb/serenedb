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
#include <string>
#include <string_view>

#include "server/catalog/definition.hpp"

namespace sdb::search {

inline constexpr std::string_view kBlockSizeOption = "block_size";
inline constexpr std::string_view kOptimizeTopKOption = "optimize_top_k";

struct StoreOptions {
  bool operator==(const StoreOptions&) const = default;

  uint32_t row_group_size = 122'880;
  uint32_t block_size = 262'144;
  uint32_t compaction_interval_ms = 1'000;
  uint32_t compaction_max_segments = 10;
  uint64_t compaction_max_segments_bytes = uint64_t{5} << 30;
  uint64_t compaction_floor_segment_bytes = uint64_t{2} << 20;
  uint64_t segment_memory_max = uint64_t{256} << 20;
  uint32_t segment_docs_max = 0;
  std::string optimize_top_k;
};

StoreOptions OptionsOf(const catalog::Options& options);

}  // namespace sdb::search
