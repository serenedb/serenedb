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

#include "iresearch/index/segment_list.hpp"

#include <absl/strings/str_cat.h>

#include <iresearch/common/json_document.hpp>
#include <iresearch/json/json_deserializer.hpp>
#include <iresearch/json/json_serializer.hpp>
#include <iresearch/storage/arena_allocator.hpp>

#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr duckdb::field_id_t kListVersion = 100;
constexpr duckdb::field_id_t kListSegments = 101;

constexpr std::string_view kSegmentList = "segment list";

[[noreturn]] void Corrupted(std::string_view source, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG(source, ": ", what));
}

}  // namespace

uint8_t CheckSegmentKinds(uint64_t kinds, std::string_view source) {
  if (kinds >= (uint64_t{1} << kFileKinds)) {
    Corrupted(source, absl::StrCat("segment file kinds ", kinds));
  }
  if ((kinds & kSegFile) == 0) {
    Corrupted(source, "a segment without its segment file");
  }
  return static_cast<uint8_t>(kinds);
}

void ThrowSegmentFileList(uint64_t kinds, std::string_view source) {
  Corrupted(source,
            absl::StrCat("a file list that does not match its kinds ", kinds));
}

void CheckSegmentFileSize(uint64_t size, std::string_view source) {
  if (size == 0) {
    Corrupted(source, "an empty segment file");
  }
}

std::string WriteSegmentList(std::span<const Segment* const> segments) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  duckdb::JSONBuilder builder{arena};
  duckdb::JsonSerializer out{builder, false, false, true};
  out.WriteProperty(kListVersion, "version",
                    duckdb::StorageVersionToDisk(BuildVersions().written));
  out.WriteList(kListSegments, "segments", segments.size(),
                [&](auto& list, duckdb::idx_t i) {
                  list.WriteObject([&](auto& entry) {
                    WriteSegmentEntry(entry, segments[i]->Entry());
                  });
                });
  duckdb::JSONStringWriter writer{duckdb::JSONWriteFlags::PRETTY};
  writer.Value(*out.GetRootObject());
  return writer.ToString();
}

std::vector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view json) {
  duckdb::JSONTreeParser parser;
  duckdb::JSONParseError error;
  const auto* root = parser.Parse(json.data(), json.size(), error);
  if (!root) {
    Corrupted(kSegmentList, duckdb::JSONCommon::FormatParseError(
                              json.data(), json.size(), error));
  }
  duckdb::JsonDeserializer in{root, duckdb::JsonDocumentSource::STORAGE};
  uint64_t version = 0;
  in.ReadProperty(kListVersion, "version", version);
  const auto list_version = duckdb::StorageVersionFromDisk(version);
  CheckStorageVersion([] { return std::string{kSegmentList}; }, list_version);
  std::vector<std::shared_ptr<const Segment>> segments;
  in.ReadList(kListSegments, "segments", [&](auto& list, duckdb::idx_t) {
    list.ReadObject([&](auto& entry) {
      const auto segment = ReadSegmentEntry(entry, list_version, kSegmentList);
      CheckStorageVersion(
        [&] { return absl::StrCat("segment ", FileName(segment.Id())); },
        segment.version);
      segments.push_back(std::make_shared<const Segment>(directory, segment));
    });
  });
  return segments;
}

}  // namespace irs
