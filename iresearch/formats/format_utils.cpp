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

#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <span>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::format_utils {
namespace {

constexpr duckdb::field_id_t kMetaFieldPacked =
  duckdb::MESSAGE_TERMINATOR_FIELD_ID - 1;

void CheckSize(const duckdb::InputFile& file, std::string_view name,
               uint64_t size) {
  if (file.GetSize() != size) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("segment file '", name, "' is ", file.GetSize(),
              " bytes, but its segment recorded it as ", size, " bytes"));
  }
}

void WriteMeta(duckdb::WriteStream& out, MetaWriter write) {
  duckdb::BinarySerializer serializer{out};
  serializer.Begin();
  write(serializer);
  serializer.End();
}

void ReadMeta(duckdb::InputFileReader& stream, MetaReader read) {
  duckdb::BinaryDeserializer deserializer{stream};
  deserializer.Begin();
  read(deserializer, stream);
  deserializer.End();
}

}  // namespace

duckdb::MemoryStream Serialized(MetaWriter write) {
  duckdb::MemoryStream raw;
  WriteMeta(raw, write);
  return raw;
}

void PackMeta(duckdb::WriteStream& out, const duckdb::MemoryStream& object,
              compression::Method method) {
  const auto plain = [&] {
    out.WriteData(object.GetData(), object.GetPosition());
  };
  SDB_IF_FAILURE("irs::MetaUnpacked") {
    plain();
    return;
  }
  const auto packed =
    compression::Compress(method, {object.GetData(), object.GetPosition()});
  if (sizeof(duckdb::field_id_t) + compression::PackedBytes(packed) >=
      object.GetPosition() - sizeof(duckdb::field_id_t)) {
    plain();
    return;
  }
  WriteMeta(out, [&](duckdb::BinarySerializer& meta) {
    meta.WriteObject(kMetaFieldPacked, "packed",
                     [&](duckdb::BinarySerializer& object) {
                       compression::WritePacked(object, packed);
                     });
  });
}

void UnpackMeta(MetaName what, std::string_view meta, MetaReader read) {
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(meta.data()), meta.size()}};
  try {
    ReadMeta(stream, [&](duckdb::BinaryDeserializer& deserializer,
                         duckdb::InputFileReader& in) {
      compression::Packed packed;
      const auto present = deserializer.ReadOptionalObject(
        kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
          packed = compression::ReadPacked(object, in);
        });
      if (!present) {
        read(deserializer, in);
        return;
      }
      const auto raw = compression::Decompress(packed);
      duckdb::InputFileReader unpacked{
        std::span{reinterpret_cast<const duckdb::data_t*>(raw.get()),
                  static_cast<size_t>(packed.frames.raw_bytes)}};
      ReadMeta(unpacked, read);
    });
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(what(), " cannot be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; it was written by a newer release of SereneDB"));
  }
}

void SealMeta(duckdb::MemoryStream& out, MetaWriter write,
              compression::Method method) {
  const auto begin = out.GetPosition();
  PackMeta(out, Serialized(write), method);
  out.Write(absl::little_endian::FromHost32(
    static_cast<uint32_t>(absl::ComputeCrc32c(View(out).substr(begin)))));
}

void ReadSealed(MetaName what, std::string_view sealed, MetaReader read) {
  SDB_ASSERT(sealed.size() >= kChecksumBytes);
  const auto meta = sealed.substr(0, sealed.size() - kChecksumBytes);
  if (static_cast<uint32_t>(absl::ComputeCrc32c(meta)) !=
      absl::little_endian::Load32(sealed.data() + meta.size())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                    ERR_MSG(what(), " does not match its checksum"));
  }
  UnpackMeta(what, meta, read);
}

std::shared_ptr<duckdb::InputFile> OpenInput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  uint64_t size, std::string_view tag, duckdb::MappedFileAccess access) {
  if (size == 0) {
    return nullptr;
  }
  const duckdb::WrittenFile written{size, tag, true};
  auto file = fs.OpenInputFile(fs.JoinPath(root, name), access, &written);
  CheckSize(*file, name, size);
  return file;
}

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(duckdb::FileSystem& fs,
                                                       std::string_view root,
                                                       std::string_view name) {
  auto path = fs.JoinPath(root, name);
  auto writer = fs.OpenFileWriter(path);
  return std::make_unique<duckdb::BufferedFileWriter>(fs, std::move(path),
                                                      std::move(writer));
}

std::unique_ptr<duckdb::BufferedFileWriter> PrepareOutput(FileTracker& tracker,
                                                          uint8_t kind) {
  auto out =
    OpenOutput(tracker.Fs(), tracker.Root(), FileName(tracker.Name(), kind));
  tracker.Add(kind);
  return out;
}

std::shared_ptr<duckdb::InputFile> CloseOutput(duckdb::BufferedFileWriter& out,
                                               FileTracker& tracker,
                                               uint8_t kind) {
  const auto size = out.Position();
  SDB_ASSERT(size != 0);
  auto tag = out.Close();
  const duckdb::WrittenFile written{size, tag};
  auto file =
    out.fs.OpenInputFile(out.path, duckdb::MappedFileAccess::RANDOM, &written);
  tracker.Closed(kind, size, std::move(tag));
  return file;
}

void LazyOutput::Open() {
  SDB_ASSERT(_tracker);
  _out = PrepareOutput(*_tracker, _kind);
}

std::shared_ptr<duckdb::InputFile> LazyOutput::Close() {
  SDB_ASSERT(_out);
  auto file = CloseOutput(*_out, *_tracker, _kind);
  _out.reset();
  return file;
}

}  // namespace irs::format_utils
