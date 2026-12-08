////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "format_utils.hpp"

#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <duckdb/common/error_data.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <limits>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::format_utils {
namespace {

constexpr duckdb::field_id_t kFieldDataCrc32c = 0;
constexpr duckdb::field_id_t kFieldMeta = 1;

void WritePackedMeta(duckdb::BinarySerializer& meta, duckdb::WriteStream& out,
                     FooterWriter write, TrackedAllocator<> alloc) {
  auto allocator = DuckAllocator(alloc);
  duckdb::MemoryStream raw{allocator};
  duckdb::BinarySerializer serializer{raw};
  serializer.Begin();
  write(serializer);
  serializer.End();
  const auto packed = compression::Compress(
    compression::kLz4, {raw.GetData(), raw.GetPosition()}, alloc);
  const auto plain = raw.GetPosition() - sizeof(duckdb::field_id_t);
  if (sizeof(duckdb::field_id_t) + compression::PackedBytes(packed) >= plain) {
    out.WriteData(raw.GetData(), plain);
    return;
  }
  meta.WriteObject(kMetaFieldPacked, "packed",
                   [&](duckdb::BinarySerializer& object) {
                     compression::WritePacked(object, packed);
                   });
}

void ReadMeta(duckdb::BinaryDeserializer& meta, duckdb::InputFileReader& stream,
              TrackedAllocator<> alloc, FooterReader read, uint64_t data_len) {
  ArenaAllocator sizes{alloc, compression::kSizeChunks};
  compression::Packed packed;
  const auto present = meta.ReadOptionalObject(
    kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
      packed = compression::ReadPacked(object, stream, sizes);
    });
  if (!present) {
    read(meta, data_len);
    return;
  }
  const auto size = packed.frames.raw_bytes;
  auto raw = MakeTrackedUniqueForOverwrite<byte_type[]>(alloc, size);
  compression::Decompress(packed.frames, packed.stored, {raw.get(), size},
                          alloc);
  duckdb::MemoryStream unpacked{raw.get(), size};
  duckdb::BinaryDeserializer deserializer{unpacked};
  deserializer.Begin();
  read(deserializer, data_len);
  deserializer.End();
}

void CheckSize(const duckdb::InputFile& file, std::string_view name,
               FileSizes sizes) {
  if (file.GetSize() != sizes.file) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("index file '", name, "' is ", file.GetSize(),
              " bytes, but the WAL recorded it as ", sizes.file, " bytes"));
  }
}

class CountedFileWriter final : public duckdb::BufferedFileWriter,
                                public Counted {
 public:
  using BufferedFileWriter::BufferedFileWriter;
};

}  // namespace

uint32_t WriteFooter(duckdb::BufferedFileWriter& out, TrackedAllocator<> alloc,
                     FooterWriter write) {
  const uint32_t data_crc32c = out.Checksum();
  const auto begin = out.Position();
  duckdb::BinarySerializer serializer{out};
  serializer.Begin();
  serializer.WritePropertyWithDefault<uint32_t>(kFieldDataCrc32c, "data_crc32c",
                                                data_crc32c, 0);
  serializer.WriteObject(kFieldMeta, "meta",
                         [&](duckdb::BinarySerializer& meta) {
                           SDB_IF_FAILURE("irs::FooterMetaUnpacked") {
                             write(meta);
                             return;
                           }
                           WritePackedMeta(meta, out, write, alloc);
                         });
  serializer.End();
  const auto size = out.Position() - begin;
  SDB_ENSURE(size <= std::numeric_limits<uint32_t>::max(), "footer of ", size,
             " bytes does not fit its 32-bit length");
  out.Write<uint32_t>(out.Checksum());
  return static_cast<uint32_t>(size);
}

Footer ReadFooter(const duckdb::InputFile& file, std::string_view name,
                  FileSizes sizes, TrackedAllocator<> alloc,
                  FooterReader read) {
  CheckSize(file, name, sizes);
  const auto length = file.GetSize();
  const uint64_t footer_len = sizes.footer;
  if (length < kFooterCrcLen || footer_len > length - kFooterCrcLen) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("footer: '", name, "' of ", length,
              " bytes cannot hold a footer of ", footer_len, " bytes"));
  }
  const uint64_t footer_and_crc = footer_len + kFooterCrcLen;
  Footer footer{.data_len = length - footer_and_crc};
  if (footer.data_len / duckdb::PageResidency::PAGE_SIZE !=
      (length - 1) / duckdb::PageResidency::PAGE_SIZE) {
    file.Prefetch(footer.data_len, footer_and_crc);
  }
  const auto footer_bytes = file.Pin(footer.data_len, footer_and_crc);
  const auto* footer_data = footer_bytes.Ptr();
  if (static_cast<uint32_t>(absl::ComputeCrc32c(
        {reinterpret_cast<const char*>(footer_data), footer_len})) !=
      absl::little_endian::Load32(footer_data + footer_len)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("footer: '", name, "' does not match its checksum"));
  }
  duckdb::InputFileReader stream{std::span{footer_data, footer_len}};
  duckdb::BinaryDeserializer deserializer{stream};
  try {
    deserializer.Begin();
    footer.data_expected_crc32c =
      deserializer.ReadPropertyWithExplicitDefault<uint32_t>(kFieldDataCrc32c,
                                                             "data_crc32c", 0);
    deserializer.ReadObject(
      kFieldMeta, "meta", [&](duckdb::BinaryDeserializer& meta) {
        ReadMeta(meta, stream, alloc, read, footer.data_len);
      });
    deserializer.End();
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("footer: '", name, "' cannot be read: ",
                            duckdb::ErrorData{e}.RawMessage(),
                            "; it was written by a newer release of SereneDB"));
  }
  file.Evict(footer.data_len, footer_and_crc);
  return footer;
}

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  TrackedAllocator<> alloc) {
  auto path = fs.JoinPath(root, name);
  auto writer = fs.OpenFileWriter(path);
  return std::unique_ptr<duckdb::BufferedFileWriter>{
    new (alloc) CountedFileWriter(fs, std::move(path), std::move(writer))};
}

std::unique_ptr<duckdb::BufferedFileWriter> PrepareOutput(
  FileTracker& tracker, uint8_t kind, TrackedAllocator<> alloc) {
  auto out = OpenOutput(tracker.Fs(), tracker.Root(),
                        FileName(tracker.Name(), kind), alloc);
  tracker.Add(kind);
  return out;
}

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out) {
  out.Close();
  return out.fs.OpenInputFile(out.path, duckdb::MappedFileAccess::RANDOM);
}

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out, FileTracker& tracker, uint8_t kind,
  uint32_t footer) {
  tracker.Closed(kind, {.file = out.Position(), .footer = footer});
  return CloseOutput(out);
}

void LazyOutput::Open() {
  SDB_ASSERT(_tracker);
  _out = PrepareOutput(*_tracker, _kind, _alloc);
}

duckdb::shared_ptr<duckdb::InputFile> LazyOutput::Close() {
  SDB_ASSERT(_out);
  auto file = CloseOutput(*_out, *_tracker, _kind, 0);
  _out.reset();
  return file;
}

}  // namespace irs::format_utils
