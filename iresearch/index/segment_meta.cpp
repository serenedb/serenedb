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

#include "iresearch/index/segment_meta.hpp"

#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <bit>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <memory>
#include <span>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr duckdb::field_id_t kSegmentVersion = 0;
constexpr duckdb::field_id_t kSegmentColumns = 1;
constexpr duckdb::field_id_t kSegmentIndex = 2;

constexpr duckdb::field_id_t kPartFile = 0;
constexpr duckdb::field_id_t kPartKinds = 1;
constexpr duckdb::field_id_t kPartSizes = 2;
constexpr duckdb::field_id_t kPartMeta = 3;
constexpr duckdb::field_id_t kPartVersion = 4;

constexpr size_t kChecksumBytes = sizeof(uint32_t);

std::string SegFileName(uint64_t id) { return FileName(FileName(id), kSegExt); }

std::string SegFile(uint64_t id) {
  return absl::StrCat("segment file '", SegFileName(id), "'");
}

[[noreturn]] void Corrupted(uint64_t id, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG(SegFile(id), " ", what));
}

[[noreturn]] void SizesMismatch(uint64_t id, const char* tag) {
  Corrupted(id, absl::StrCat("lists sizes that do not match its ", tag));
}

uint8_t NextKind(uint8_t& kinds) noexcept {
  const auto kind = static_cast<uint8_t>(std::countr_zero(kinds));
  kinds = static_cast<uint8_t>(kinds & (kinds - 1));
  return kind;
}

void WritePart(duckdb::BinarySerializer& out, duckdb::field_id_t field,
               const char* tag, const SegmentFiles& files, uint8_t mask,
               uint64_t file, duckdb::StorageVersion version,
               const std::string& meta) {
  const uint8_t kinds = files.kinds & mask;
  out.WriteOptionalObject(
    field, tag, kinds != 0 || !meta.empty(),
    [&](duckdb::BinarySerializer& part) {
      SDB_ASSERT(version != duckdb::StorageVersion::INVALID);
      part.WriteProperty<uint64_t>(kPartFile, "file", file);
      part.WritePropertyWithDefault<uint8_t>(kPartKinds, "kinds", kinds, 0);
      auto rest = kinds;
      part.WriteOptionalList(
        kPartSizes, "sizes", static_cast<duckdb::idx_t>(std::popcount(kinds)),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
          list.WriteElement<uint64_t>(files.sizes[NextKind(rest)]);
        });
      part.WritePropertyWithDefault(kPartMeta, "meta", meta);
      part.WritePropertyWithDefault<uint64_t>(
        kPartVersion, "version", duckdb::StorageVersionToDisk(version),
        duckdb::StorageVersionToDisk(files.version));
    });
}

void ReadMeta(duckdb::BinaryDeserializer& part, duckdb::InputFileReader& stream,
              uint64_t id, const char* tag, std::string& meta) {
  const bool present = part.OnOptionalPropertyBegin(kPartMeta, "meta");
  if (present) {
    const auto size = part.ReadUnsignedInt32();
    const auto* bytes = stream.Peek(size);
    if (!bytes) {
      Corrupted(id, absl::StrCat("ends inside its ", tag, " metadata"));
    }
    meta.assign(reinterpret_cast<const char*>(bytes), size);
    stream.Consume(size);
  }
  part.OnOptionalPropertyEnd(present);
}

void ReadPart(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
              duckdb::field_id_t field, const char* tag, uint8_t mask,
              const StorageVersions& build, SegmentFiles& files, uint64_t& file,
              duckdb::StorageVersion& version, std::string& meta) {
  in.ReadOptionalObject(field, tag, [&](duckdb::BinaryDeserializer& part) {
    file = part.ReadProperty<uint64_t>(kPartFile, "file");
    const auto kinds =
      part.ReadPropertyWithExplicitDefault<uint8_t>(kPartKinds, "kinds", 0);
    if ((kinds & ~mask) != 0) {
      Corrupted(files.id, absl::StrCat("lists unknown files in its ", tag));
    }
    auto rest = kinds;
    part.ReadOptionalList(
      kPartSizes, "sizes",
      [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
        if (rest == 0) {
          SizesMismatch(files.id, tag);
        }
        files.sizes[NextKind(rest)] = list.ReadElement<uint64_t>();
      });
    if (rest != 0) {
      SizesMismatch(files.id, tag);
    }
    files.kinds |= kinds;
    ReadMeta(part, stream, files.id, tag, meta);
    version = duckdb::StorageVersionFromDisk(
      part.ReadPropertyWithExplicitDefault<uint64_t>(
        kPartVersion, "version", duckdb::StorageVersionToDisk(files.version)));
    if (!Readable(build, version)) {
      RefuseStorageVersion(
        build, absl::StrCat("the ", tag, " part of ", SegFile(files.id)),
        version);
    }
  });
}

}  // namespace

SegmentFiles SegFileOnly(uint64_t id, uint64_t size) {
  SegmentFiles files{.id = id, .columns = 0, .index = 0, .kinds = kSegFile};
  files.sizes[KindIndex(kSegFile)] = size;
  return files;
}

SegmentRecord DeserializeSegment(uint64_t id, std::string_view bytes,
                                 const StorageVersions& versions) {
  if (bytes.size() < kChecksumBytes) {
    Corrupted(id, absl::StrCat("of ", bytes.size(), " bytes is truncated"));
  }
  const auto body = bytes.substr(0, bytes.size() - kChecksumBytes);
  if (static_cast<uint32_t>(absl::ComputeCrc32c(body)) !=
      absl::little_endian::Load32(bytes.data() + body.size())) {
    Corrupted(id, "does not match its checksum");
  }
  SegmentRecord record{.files = SegFileOnly(id, bytes.size())};
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(body.data()), body.size()}};
  auto& files = record.files;
  const auto what = [&] { return SegFile(id); };
  format_utils::Deserialize(what, stream, [&](duckdb::BinaryDeserializer& in) {
    files.version = duckdb::StorageVersionFromDisk(
      in.ReadProperty<uint64_t>(kSegmentVersion, "version"));
    if (!Readable(versions, files.version)) {
      RefuseStorageVersion(versions, SegFile(id), files.version);
    }
    ReadPart(in, stream, kSegmentColumns, "columns", kColumnFiles, versions,
             files, files.columns, files.columns_version, record.meta.columns);
    ReadPart(in, stream, kSegmentIndex, "index", kIndexFiles, versions, files,
             files.index, files.index_version, record.meta.index);
  });
  return record;
}

void WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                  const SegmentMeta& meta) {
  SDB_ASSERT(files.version != duckdb::StorageVersion::INVALID);
  auto out = format_utils::PrepareOutput(tracker, kSegFile);
  format_utils::Serialize(*out, [&](duckdb::BinarySerializer& serializer) {
    serializer.WriteProperty<uint64_t>(
      kSegmentVersion, "version", duckdb::StorageVersionToDisk(files.version));
    WritePart(serializer, kSegmentColumns, "columns", files, kColumnFiles,
              files.columns, files.columns_version, meta.columns);
    WritePart(serializer, kSegmentIndex, "index", files, kIndexFiles,
              files.index, files.index_version, meta.index);
  });
  out->Write(absl::little_endian::FromHost32(out->Checksum()));
  tracker.Closed(kSegFile, out->Position());
  out->Close();
}

SegmentRecord ReadSegment(const SegmentDirectory& directory, uint64_t id,
                          uint64_t size) {
  auto& fs = directory.Fs();
  const auto path = fs.JoinPath(directory.Root(), SegFileName(id));
  const auto check = [&](uint64_t found) {
    if (found != size) {
      Corrupted(
        id, absl::StrCat("is ", found, " bytes, but the WAL recorded it as ",
                         size, " bytes"));
    }
  };
  if (const auto blocks = fs.OpenBlockFile(path)) {
    check(blocks->GetSize());
    const auto pin = blocks->Pin(0, size);
    return DeserializeSegment(
      id, {reinterpret_cast<const char*>(pin.Ptr()), pin.Size()},
      directory.Versions());
  }
  const auto handle = fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
  check(handle->GetFileSize());
  const auto bytes = std::make_unique_for_overwrite<char[]>(size);
  handle->Read(duckdb::QueryContext{}, bytes.get(), size, 0);
  return DeserializeSegment(id, {bytes.get(), size}, directory.Versions());
}

}  // namespace irs
