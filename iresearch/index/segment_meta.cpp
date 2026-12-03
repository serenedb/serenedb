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
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr duckdb::field_id_t kSegmentColumns = 0;
constexpr duckdb::field_id_t kSegmentIndex = 1;

constexpr duckdb::field_id_t kPartFile = 0;
constexpr duckdb::field_id_t kPartKinds = 1;
constexpr duckdb::field_id_t kPartSizes = 2;
constexpr duckdb::field_id_t kPartMeta = 3;

constexpr size_t kChecksumBytes = sizeof(uint32_t);

[[noreturn]] void Corrupted(uint64_t id, std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INDEX_CORRUPTED),
    ERR_MSG("segment file '", FileName(FileName(id), kSegExt), "' ", what));
}

void WritePart(duckdb::BinarySerializer& out, duckdb::field_id_t field,
               const char* tag, const SegmentFiles& files, uint8_t mask,
               uint64_t file, const std::string& meta) {
  const uint8_t kinds = files.kinds & mask;
  out.WriteOptionalObject(
    field, tag, kinds != 0 || !meta.empty(),
    [&](duckdb::BinarySerializer& part) {
      std::vector<uint64_t> sizes;
      for (size_t kind = 0; kind != kFileKinds; ++kind) {
        if ((kinds & (1U << kind)) != 0) {
          sizes.push_back(files.sizes[kind]);
        }
      }
      part.WriteProperty<uint64_t>(kPartFile, "file", file);
      part.WritePropertyWithDefault<uint8_t>(kPartKinds, "kinds", kinds, 0);
      part.WriteOptionalList(
        kPartSizes, "sizes", sizes.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          list.WriteElement<uint64_t>(sizes[i]);
        });
      if (!meta.empty()) {
        part.WriteProperty(kPartMeta, "meta", meta);
      }
    });
}

void ReadPart(duckdb::BinaryDeserializer& in, duckdb::field_id_t field,
              const char* tag, uint8_t mask, SegmentFiles& files,
              uint64_t& file, std::string& meta) {
  in.ReadOptionalObject(field, tag, [&](duckdb::BinaryDeserializer& part) {
    file = part.ReadProperty<uint64_t>(kPartFile, "file");
    const auto kinds =
      part.ReadPropertyWithExplicitDefault<uint8_t>(kPartKinds, "kinds", 0);
    if ((kinds & ~mask) != 0) {
      Corrupted(files.id, absl::StrCat("lists unknown files in its ", tag));
    }
    std::vector<uint64_t> sizes;
    part.ReadOptionalList(
      kPartSizes, "sizes",
      [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
        sizes.push_back(list.ReadElement<uint64_t>());
      });
    if (sizes.size() != static_cast<size_t>(std::popcount(kinds))) {
      Corrupted(files.id,
                absl::StrCat("has ", sizes.size(), " sizes for ",
                             std::popcount(kinds), " ", tag, " files"));
    }
    auto size = sizes.begin();
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((kinds & (1U << kind)) != 0) {
        files.sizes[kind] = *size++;
      }
    }
    files.kinds |= kinds;
    meta = part.ReadPropertyWithDefault<std::string>(kPartMeta, "meta");
  });
}

}  // namespace

SegmentFiles SegFileOnly(uint64_t id, uint64_t size) {
  SegmentFiles files{.id = id, .columns = id, .index = id, .kinds = kSegFile};
  files.sizes[KindIndex(kSegFile)] = size;
  return files;
}

std::string SerializeSegment(const SegmentFiles& files,
                             const SegmentMeta& meta) {
  auto bytes = format_utils::Serialize([&](duckdb::BinarySerializer& out) {
    WritePart(out, kSegmentColumns, "columns", files, kColumnFiles,
              files.columns, meta.columns);
    WritePart(out, kSegmentIndex, "index", files, kIndexFiles, files.index,
              meta.index);
  });
  const auto checksum = static_cast<uint32_t>(absl::ComputeCrc32c(bytes));
  bytes.resize(bytes.size() + kChecksumBytes);
  absl::little_endian::Store32(bytes.data() + bytes.size() - kChecksumBytes,
                               checksum);
  return bytes;
}

SegmentRecord DeserializeSegment(uint64_t id, std::string_view bytes) {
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
  duckdb::BinaryDeserializer in{stream};
  try {
    in.Begin();
    ReadPart(in, kSegmentColumns, "columns", kColumnFiles, record.files,
             record.files.columns, record.meta.columns);
    ReadPart(in, kSegmentIndex, "index", kIndexFiles, record.files,
             record.files.index, record.meta.index);
    in.End();
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("segment file '", FileName(FileName(id), kSegExt),
              "' cannot be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; it was written by a newer release of SereneDB"));
  }
  return record;
}

void WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                  const SegmentMeta& meta) {
  const auto bytes = SerializeSegment(files, meta);
  auto out = format_utils::PrepareOutput(tracker, kSegFile);
  out->WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
                 bytes.size());
  tracker.Closed(kSegFile, out->Position());
  out->Close();
}

SegmentRecord ReadSegment(duckdb::FileSystem& fs, std::string_view root,
                          uint64_t id, uint64_t size) {
  const auto file =
    fs.OpenInputFile(fs.JoinPath(root, FileName(FileName(id), kSegExt)),
                     duckdb::MappedFileAccess::SEQUENTIAL);
  if (file->GetSize() != size) {
    Corrupted(
      id, absl::StrCat("is ", file->GetSize(),
                       " bytes, but the WAL recorded it as ", size, " bytes"));
  }
  std::string bytes(size, '\0');
  file->ReadOnce(0, reinterpret_cast<duckdb::data_ptr_t>(bytes.data()), size);
  return DeserializeSegment(id, bytes);
}

}  // namespace irs
