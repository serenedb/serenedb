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

#include <bit>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr duckdb::field_id_t kEntryVersion = 100;
constexpr duckdb::field_id_t kEntrySegmentId = 101;
constexpr duckdb::field_id_t kEntryRows = 102;
constexpr duckdb::field_id_t kEntryFiles = 103;

constexpr duckdb::field_id_t kFileKind = 100;
constexpr duckdb::field_id_t kFileId = 101;
constexpr duckdb::field_id_t kFileSize = 102;
constexpr duckdb::field_id_t kFileEtag = 103;

constexpr duckdb::field_id_t kListVersion = 100;
constexpr duckdb::field_id_t kListSegments = 101;

constexpr std::string_view kSegmentList = "segment list";

[[noreturn]] void Corrupted(std::string_view source, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG(source, ": ", what));
}

}  // namespace

void WriteSegmentEntry(duckdb::BinarySerializer& out,
                       const SegmentEntry& segment) {
  const auto& files = segment.files;
  SDB_ASSERT((files.kinds & kSegFile) != 0);
  out.WritePropertyWithDefault<uint64_t>(
    kEntryVersion, "version", duckdb::StorageVersionToDisk(segment.version),
    duckdb::StorageVersionToDisk(BuildVersions().written));
  out.WriteProperty<uint64_t>(kEntrySegmentId, "segment_id", files.id);
  out.WriteProperty<uint32_t>(kEntryRows, "rows", segment.rows);
  auto rest = files.kinds;
  out.WriteList(
    kEntryFiles, "files", static_cast<duckdb::idx_t>(std::popcount(rest)),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
      const auto kind = static_cast<uint8_t>(1U << std::countr_zero(rest));
      rest &= static_cast<uint8_t>(rest - 1);
      SDB_ASSERT(files.Size(kind) != 0);
      list.WriteObject([&](duckdb::BinarySerializer& file) {
        file.WriteProperty<uint64_t>(kFileKind, "kind", kind);
        file.WritePropertyWithDefault<uint64_t>(kFileId, "id", files.Id(kind),
                                                files.id);
        file.WriteProperty<uint64_t>(kFileSize, "size", files.Size(kind));
        // Reserved for the ETag of a file on an object store: always
        // written as nullopt for now.
        file.OnOptionalPropertyBegin(kFileEtag, "etag", false);
        file.OnOptionalPropertyEnd(false);
      });
    });
}

SegmentEntry ReadSegmentEntry(duckdb::BinaryDeserializer& in,
                              duckdb::StorageVersion version,
                              std::string_view source) {
  SegmentEntry segment;
  auto& files = segment.files;
  segment.version =
    duckdb::StorageVersionFromDisk(in.ReadPropertyWithExplicitDefault<uint64_t>(
      kEntryVersion, "version", duckdb::StorageVersionToDisk(version)));
  files.id = in.ReadProperty<uint64_t>(kEntrySegmentId, "segment_id");
  segment.rows = in.ReadProperty<uint32_t>(kEntryRows, "rows");
  in.ReadList(
    kEntryFiles, "files",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& file) {
        const auto kind = file.ReadProperty<uint64_t>(kFileKind, "kind");
        const auto id = file.ReadPropertyWithExplicitDefault<uint64_t>(
          kFileId, "id", files.id);
        const auto size = file.ReadProperty<uint64_t>(kFileSize, "size");
        // Reserved for the ETag of a file on an object store: read and
        // not used for now.
        file.ReadPropertyWithDefault<std::string>(kFileEtag, "etag");
        if (!std::has_single_bit(kind) || kind >= (uint64_t{1} << kFileKinds) ||
            (files.kinds & kind) != 0) {
          Corrupted(source, absl::StrCat("a segment file of kind ", kind));
        }
        if (size == 0) {
          Corrupted(source, "an empty segment file");
        }
        files.Add(static_cast<uint8_t>(kind), id, size);
      });
    });
  if ((files.kinds & kSegFile) == 0) {
    Corrupted(source, "a segment without its segment file");
  }
  return segment;
}

duckdb::MemoryStream WriteSegmentList(
  std::span<const Segment* const> segments) {
  return format_utils::Serialized([&](duckdb::BinarySerializer& out) {
    out.WriteProperty<uint64_t>(
      kListVersion, "version",
      duckdb::StorageVersionToDisk(BuildVersions().written));
    out.WriteList(kListSegments, "segments", segments.size(),
                  [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
                    const auto& segment = *segments[i];
                    list.WriteObject([&](duckdb::BinarySerializer& entry) {
                      WriteSegmentEntry(entry, {
                                                 .files = segment.Files(),
                                                 .rows = segment.Docs(),
                                                 .version = segment.Version(),
                                               });
                    });
                  });
  });
}

std::vector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view bytes) {
  std::vector<std::shared_ptr<const Segment>> segments;
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(bytes.data()), bytes.size()}};
  duckdb::BinaryDeserializer in{stream};
  in.Begin();
  const auto version = duckdb::StorageVersionFromDisk(
    in.ReadProperty<uint64_t>(kListVersion, "version"));
  CheckStorageVersion(kSegmentList, version);
  in.ReadList(kListSegments, "segments",
              [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                list.ReadObject([&](duckdb::BinaryDeserializer& entry) {
                  auto segment = ReadSegmentEntry(entry, version, kSegmentList);
                  CheckStorageVersion(
                    absl::StrCat("segment ", FileName(segment.Id())),
                    segment.version);
                  segments.push_back(std::make_shared<const Segment>(
                    directory, segment.rows, segment.files, segment.version));
                });
              });
  in.End();
  return segments;
}

}  // namespace irs
