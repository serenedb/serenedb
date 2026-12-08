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

#include <absl/strings/str_cat.h>

#include <duckdb/common/error_data.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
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
      ERR_MSG("index file '", name, "' is ", file.GetSize(),
              " bytes, but its segment recorded it as ", size, " bytes"));
  }
}

void Deserialize(MetaName what, duckdb::InputFileReader& stream,
                 MetaReader read) {
  duckdb::BinaryDeserializer deserializer{stream};
  try {
    deserializer.Begin();
    read(deserializer, stream);
    deserializer.End();
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(what(), " cannot be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; it was written by a newer release of SereneDB"));
  }
}

}  // namespace

duckdb::MemoryStream Serialized(MetaWriter write) {
  duckdb::MemoryStream raw;
  {
    duckdb::BinarySerializer serializer{raw};
    serializer.Begin();
    write(serializer);
    serializer.End();
  }
  return raw;
}

void PackMeta(duckdb::WriteStream& out, const duckdb::MemoryStream& object) {
  const auto plain = [&] {
    out.WriteData(object.GetData(), object.GetPosition());
  };
  SDB_IF_FAILURE("irs::MetaUnpacked") {
    plain();
    return;
  }
  const auto packed = compression::Compress(
    compression::kLz4, {object.GetData(), object.GetPosition()});
  if (sizeof(duckdb::field_id_t) + compression::PackedBytes(packed) >=
      object.GetPosition() - sizeof(duckdb::field_id_t)) {
    plain();
    return;
  }
  duckdb::BinarySerializer meta{out};
  meta.Begin();
  meta.WriteObject(kMetaFieldPacked, "packed",
                   [&](duckdb::BinarySerializer& object) {
                     compression::WritePacked(object, packed);
                   });
  meta.End();
}

void UnpackMeta(MetaName what, std::string_view meta, MetaReader read) {
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(meta.data()), meta.size()}};
  Deserialize(
    what, stream,
    [&](duckdb::BinaryDeserializer& deserializer, duckdb::InputFileReader&) {
      compression::Packed packed;
      const auto present = deserializer.ReadOptionalObject(
        kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
          packed = compression::ReadPacked(object, stream);
        });
      if (!present) {
        read(deserializer, stream);
        return;
      }
      const auto raw = compression::Decompress(packed);
      duckdb::InputFileReader unpacked{
        std::span{reinterpret_cast<const duckdb::data_t*>(raw.get()),
                  static_cast<size_t>(packed.frames.raw_bytes)}};
      duckdb::BinaryDeserializer inner{unpacked};
      inner.Begin();
      read(inner, unpacked);
      inner.End();
    });
}

duckdb::shared_ptr<duckdb::InputFile> OpenInput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  uint64_t size, duckdb::MappedFileAccess access) {
  if (size == 0) {
    return nullptr;
  }
  auto file = fs.OpenInputFile(fs.JoinPath(root, name), access);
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

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out) {
  out.Close();
  return out.fs.OpenInputFile(out.path, duckdb::MappedFileAccess::RANDOM);
}

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out, FileTracker& tracker, uint8_t kind) {
  SDB_ASSERT(out.Position() != 0);
  tracker.Closed(kind, out.Position());
  return CloseOutput(out);
}

void LazyOutput::Open() {
  SDB_ASSERT(_tracker);
  _out = PrepareOutput(*_tracker, _kind);
}

duckdb::shared_ptr<duckdb::InputFile> LazyOutput::Close() {
  SDB_ASSERT(_out);
  auto file = CloseOutput(*_out, *_tracker, _kind);
  _out.reset();
  return file;
}

}  // namespace irs::format_utils
