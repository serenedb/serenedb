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
#include <duckdb/common/file_system.hpp>
#include <string>
#include <string_view>

#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct SegmentRecord {
  SegmentFiles files;
  SegmentMeta meta;
};

SegmentFiles SegFileOnly(uint64_t id, uint64_t size);

std::string SerializeSegment(const SegmentFiles& files,
                             const SegmentMeta& meta);

SegmentRecord DeserializeSegment(uint64_t id, std::string_view bytes);

void WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                  const SegmentMeta& meta);

SegmentRecord ReadSegment(duckdb::FileSystem& fs, std::string_view root,
                          uint64_t id, uint64_t size);

}  // namespace irs
