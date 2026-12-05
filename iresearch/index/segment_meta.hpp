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
#include <duckdb_versions/storage_version.hpp>
#include <memory>
#include <string_view>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/store/storage.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct SegmentMetaView {
  std::string_view columns;
  std::string_view index;
};

struct SegmentVersions {
  duckdb::StorageVersion columns = duckdb::StorageVersion::INVALID;
  duckdb::StorageVersion index = duckdb::StorageVersion::INVALID;
};

struct SegmentRecord {
  SegmentFiles files;
  SegmentMetaView meta;
  SegmentVersions versions;
  std::unique_ptr<char[]> bytes;
};

SegmentRecord DeserializeSegment(uint64_t id, std::string_view bytes);

void WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                  SegmentMetaView meta, SegmentVersions versions);

SegmentRecord ReadSegment(const SegmentDirectory& directory, uint64_t id,
                          uint64_t size);

SegmentRecord ReadSegment(const SegmentDirectory& directory,
                          const SegmentFiles& files);

}  // namespace irs
