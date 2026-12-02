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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <bit>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <limits>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::format_utils {
namespace {

constexpr duckdb::field_id_t kFieldDataCrc32c = 0;
constexpr duckdb::field_id_t kFieldMeta = 1;

void WritePackedMeta(duckdb::BinarySerializer& meta, duckdb::WriteStream& out,
                     FooterWriter write) {
  duckdb::MemoryStream raw;
  duckdb::BinarySerializer serializer{raw};
  serializer.Begin();
  write(serializer);
  serializer.End();
  const auto packed = compression::Compress(compression::kLz4,
                                            {raw.GetData(), raw.GetPosition()});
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
              FooterReader read, uint64_t data_len) {
  compression::Packed packed;
  const auto present = meta.ReadOptionalObject(
    kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
      packed = compression::ReadPacked(object, stream);
    });
  if (!present) {
    read(meta, data_len);
    return;
  }
  const auto raw = compression::Decompress(packed);
  duckdb::MemoryStream unpacked{raw.get(), packed.frames.raw_bytes};
  duckdb::BinaryDeserializer deserializer{unpacked};
  deserializer.Begin();
  read(deserializer, data_len);
  deserializer.End();
}

[[noreturn]] void Unreadable(std::string_view name,
                             const duckdb::SerializationException& e) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("footer: '", name, "' cannot be read: ",
                          duckdb::ErrorData{e}.RawMessage(),
                          "; it was written by a newer release of SereneDB"));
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

}  // namespace

uint32_t WriteFooter(duckdb::BufferedFileWriter& out, FooterWriter write) {
  return WriteFooter(out, write, out.Checksum());
}

uint32_t WriteFooter(duckdb::BufferedFileWriter& out, FooterWriter write,
                     uint32_t data_crc32c) {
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
                           WritePackedMeta(meta, out, write);
                         });
  serializer.End();
  const auto size = out.Position() - begin;
  SDB_ENSURE(size <= std::numeric_limits<uint32_t>::max(), "footer of ", size,
             " bytes does not fit its 32-bit length");
  out.Write<uint32_t>(out.Checksum());
  return static_cast<uint32_t>(size);
}

Footer ReadFooter(const duckdb::InputFile& file, std::string_view name,
                  FileSizes sizes, FooterReader read) {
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
    deserializer.ReadObject(kFieldMeta, "meta",
                            [&](duckdb::BinaryDeserializer& meta) {
                              ReadMeta(meta, stream, read, footer.data_len);
                            });
    deserializer.End();
  } catch (const duckdb::SerializationException& e) {
    Unreadable(name, e);
  }
  file.Evict(footer.data_len, footer_and_crc);
  return footer;
}

std::string WriteMetaBlob(FooterWriter write) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer serializer{stream};
  serializer.Begin();
  write(serializer);
  serializer.End();
  return {reinterpret_cast<const char*>(stream.GetData()),
          stream.GetPosition()};
}

void ReadMetaBlob(std::string_view name, std::string_view blob,
                  absl::FunctionRef<void(duckdb::BinaryDeserializer&)> read) {
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(const_cast<char*>(blob.data())),
    blob.size()};
  duckdb::BinaryDeserializer deserializer{stream};
  try {
    deserializer.Begin();
    read(deserializer);
    deserializer.End();
  } catch (const duckdb::SerializationException& e) {
    Unreadable(name, e);
  }
}

uint32_t WriteSegmentFile(duckdb::BufferedFileWriter& out, uint32_t data_crc32c,
                          std::span<const StreamChunks> streams,
                          std::string_view columns, std::string_view index) {
  const auto write = [&](duckdb::BinarySerializer& meta) {
    meta.WriteList(
      kSegmentFileStreams, "streams", streams.size(),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
        const auto& stream = streams[i];
        list.WriteObject([&](duckdb::BinarySerializer& object) {
          object.WriteProperty<uint8_t>(kStreamKind, "kind",
                                        static_cast<uint8_t>(stream.key.kind));
          if (PerField(stream.key.kind)) {
            object.WriteProperty<uint64_t>(kStreamField, "field",
                                           stream.key.field);
          }
          object.WriteProperty<uint64_t>(kStreamSize, "size", stream.size);
          object.WriteList(
            kStreamChunks, "chunks", stream.chunks.size(),
            [&](duckdb::BinarySerializer::List& chunks, duckdb::idx_t c) {
              chunks.WriteElement<uint64_t>(stream.chunks[c] / kChunkAlignment);
            });
        });
      });
    meta.WritePropertyWithDefault<std::string>(
      kSegmentFileColumns, "columns", std::string{columns}, std::string{});
    meta.WritePropertyWithDefault<std::string>(
      kSegmentFileIndex, "index", std::string{index}, std::string{});
  };
  return WriteFooter(out, write, data_crc32c);
}

SegmentFileMeta ReadSegmentFile(const duckdb::InputFile& file,
                                std::string_view name, FileSizes sizes) {
  SegmentFileMeta result;
  const auto corrupted = [&](auto&&... args) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                    ERR_MSG("segment file '", name, "' ", args...));
  };
  result.data_crc32c =
    ReadFooter(
      file, name, sizes,
      [&](duckdb::BinaryDeserializer& in, uint64_t data_len) {
        std::vector<std::pair<uint64_t, uint64_t>> ranges;
        in.ReadList(
          kSegmentFileStreams, "streams",
          [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
            list.ReadObject([&](duckdb::BinaryDeserializer& object) {
              auto& stream = result.streams.emplace_back();
              const auto kind =
                object.ReadProperty<uint8_t>(kStreamKind, "kind");
              if (kind >= kStreamKinds) {
                corrupted("lists a stream of kind ", kind);
              }
              stream.key.kind = static_cast<StreamKind>(kind);
              if (PerField(stream.key.kind)) {
                stream.key.field =
                  object.ReadProperty<uint64_t>(kStreamField, "field");
              }
              stream.size = object.ReadProperty<uint64_t>(kStreamSize, "size");
              object.ReadList(
                kStreamChunks, "chunks",
                [&](duckdb::BinaryDeserializer::List& chunks, duckdb::idx_t) {
                  const auto at = chunks.ReadElement<uint64_t>();
                  if (at > data_len / kChunkAlignment) {
                    corrupted("lists a chunk past its data of ", data_len,
                              " bytes");
                  }
                  stream.chunks.push_back(at * kChunkAlignment);
                });
              if (stream.size == 0 ||
                  stream.chunks.size() !=
                    (stream.size + kChunkBytes - 1) / kChunkBytes) {
                corrupted("lists a stream of ", stream.size, " bytes in ",
                          stream.chunks.size(), " chunks");
              }
              for (size_t i = 0; i != stream.chunks.size(); ++i) {
                const auto size =
                  std::min(kChunkBytes, stream.size - i * kChunkBytes);
                if (size > data_len - stream.chunks[i]) {
                  corrupted("lists a chunk past its data of ", data_len,
                            " bytes");
                }
                ranges.emplace_back(stream.chunks[i], size);
              }
            });
          });
        absl::c_sort(ranges);
        for (size_t i = 1; i < ranges.size(); ++i) {
          if (ranges[i - 1].first + ranges[i - 1].second > ranges[i].first)
            [[unlikely]] {
            corrupted("lists overlapping chunks");
          }
        }
        if (!absl::c_is_sorted(
              result.streams,
              [](const StreamChunks& a, const StreamChunks& b) {
                return a.key < b.key;
              }) ||
            absl::c_adjacent_find(
              result.streams, [](const StreamChunks& a, const StreamChunks& b) {
                return a.key == b.key;
              }) != result.streams.end()) {
          corrupted("lists its streams out of order");
        }
        result.columns = in.ReadPropertyWithExplicitDefault<std::string>(
          kSegmentFileColumns, "columns", std::string{});
        result.index = in.ReadPropertyWithExplicitDefault<std::string>(
          kSegmentFileIndex, "index", std::string{});
      })
      .data_expected_crc32c;
  return result;
}

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(duckdb::FileSystem& fs,
                                                       std::string_view root,
                                                       std::string_view name) {
  auto path = fs.JoinPath(root, name);
  auto writer = fs.OpenFileWriter(path);
  return std::make_unique<duckdb::BufferedFileWriter>(fs, std::move(path),
                                                      std::move(writer));
}

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out) {
  out.Close();
  return out.fs.OpenInputFile(out.path, duckdb::MappedFileAccess::RANDOM);
}

void LazyOutput::Open() {
  SDB_ASSERT(_tracker);
  _out = _tracker->File().Open(_key);
}

void LazyOutput::Close() {
  SDB_ASSERT(_out);
  _tracker->File().Close(_key, *_out);
  _out.reset();
}

}  // namespace irs::format_utils
