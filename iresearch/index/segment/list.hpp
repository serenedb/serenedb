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

#include <bit>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/serializer/serialization_traits.hpp"
#include "iresearch/utils/serializer/storage_version.hpp"

namespace irs {

inline constexpr duckdb::field_id_t kEntryVersion = 100;
inline constexpr duckdb::field_id_t kEntryId = 101;
inline constexpr duckdb::field_id_t kEntryRows = 102;
inline constexpr duckdb::field_id_t kEntryKinds = 103;
inline constexpr duckdb::field_id_t kEntryFiles = 104;

inline constexpr duckdb::field_id_t kEntryFileId = 100;
inline constexpr duckdb::field_id_t kEntryFileSize = 101;
inline constexpr duckdb::field_id_t kEntryFileTag = 102;

uint8_t CheckSegmentKinds(uint64_t kinds, std::string_view source);
[[noreturn]] void ThrowSegmentFileList(uint64_t kinds, std::string_view source);
void CheckSegmentFileSize(uint64_t size, std::string_view source);

void WriteSegmentEntry(auto& out, const SegmentEntry& segment) {
  const auto& files = segment.files;
  SDB_ASSERT((files.kinds & kSegFile) != 0);
  out.WritePropertyWithDefault(kEntryVersion, "version",
                               std::to_underlying(segment.version),
                               std::to_underlying(BuildVersions().written));
  out.WriteProperty(kEntryId, "id", files.id);
  out.WriteProperty(kEntryRows, "rows", segment.rows);
  out.WriteProperty(kEntryKinds, "kinds", uint64_t{files.kinds});
  auto rest = files.kinds;
  out.WriteList(
    kEntryFiles, "files", static_cast<duckdb::idx_t>(std::popcount(rest)),
    [&](auto& list, duckdb::idx_t) {
      const auto kind = LowestKind(rest);
      rest = PopBit(rest);
      SDB_ASSERT(files.Size(kind) != 0);
      list.WriteObject([&](auto& file) {
        file.WritePropertyWithDefault(kEntryFileId, "id", files.Id(kind),
                                      files.id);
        file.WriteProperty(kEntryFileSize, "size", files.Size(kind));
        file.WritePropertyWithDefault(kEntryFileTag, "tag", files.Tag(kind),
                                      std::string{});
      });
    });
}

SegmentEntry ReadSegmentEntry(auto& in, duckdb::StorageVersion version,
                              std::string_view source) {
  SegmentEntry segment;
  auto& files = segment.files;
  segment.version =
    static_cast<duckdb::StorageVersion>(in.ReadPropertyWithExplicitDefault(
      kEntryVersion, "version", std::to_underlying(version)));
  in.ReadProperty(kEntryId, "id", files.id);
  in.ReadProperty(kEntryRows, "rows", segment.rows);
  uint64_t kinds = 0;
  in.ReadProperty(kEntryKinds, "kinds", kinds);
  auto rest = CheckSegmentKinds(kinds, source);
  in.ReadList(kEntryFiles, "files", [&](auto& list, duckdb::idx_t) {
    if (rest == 0) {
      ThrowSegmentFileList(kinds, source);
    }
    const auto kind = LowestKind(rest);
    rest = PopBit(rest);
    list.ReadObject([&](auto& file) {
      const auto id =
        file.ReadPropertyWithExplicitDefault(kEntryFileId, "id", files.id);
      uint64_t size = 0;
      file.ReadProperty(kEntryFileSize, "size", size);
      CheckSegmentFileSize(size, source);
      files.Add(kind, id, size,
                file.ReadPropertyWithExplicitDefault(kEntryFileTag, "tag",
                                                     std::string{}));
    });
  });
  if (rest != 0) {
    ThrowSegmentFileList(kinds, source);
  }
  return segment;
}

std::string WriteSegmentList(std::span<const Segment* const> segments);

TrackedVector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view json);

}  // namespace irs
