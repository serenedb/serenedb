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

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::format_utils {

std::string Bytes(const duckdb::MemoryStream& stream) {
  return {reinterpret_cast<const char*>(stream.GetData()),
          static_cast<size_t>(stream.GetPosition())};
}

void Serialize(duckdb::WriteStream& stream, MetaWriter write) {
  duckdb::BinarySerializer serializer{stream};
  serializer.Begin();
  write(serializer);
  serializer.End();
}

std::string Serialize(MetaWriter write) {
  duckdb::MemoryStream raw;
  Serialize(raw, write);
  return Bytes(raw);
}

void Deserialize(absl::FunctionRef<std::string()> what,
                 duckdb::ReadStream& stream, MetaReader read) {
  duckdb::BinaryDeserializer deserializer{stream};
  try {
    deserializer.Begin();
    read(deserializer);
    deserializer.End();
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(what(), " cannot be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; it was written by a newer release of SereneDB"));
  }
}

std::string PackMeta(MetaWriter write) {
  auto raw = Serialize(write);
  SDB_IF_FAILURE("irs::MetaUnpacked") { return raw; }
  const auto packed = compression::Compress(
    compression::kLz4,
    {reinterpret_cast<const byte_type*>(raw.data()), raw.size()});
  const auto plain = raw.size() - sizeof(duckdb::field_id_t);
  if (sizeof(duckdb::field_id_t) + compression::PackedBytes(packed) >= plain) {
    return raw;
  }
  return Serialize([&](duckdb::BinarySerializer& meta) {
    meta.WriteObject(kMetaFieldPacked, "packed",
                     [&](duckdb::BinarySerializer& object) {
                       compression::WritePacked(object, packed);
                     });
  });
}

void UnpackMeta(std::string_view what, std::string_view meta, MetaReader read) {
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(meta.data()), meta.size()}};
  const auto name = [&] { return std::string{what}; };
  Deserialize(name, stream, [&](duckdb::BinaryDeserializer& deserializer) {
    compression::Packed packed;
    const auto present = deserializer.ReadOptionalObject(
      kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
        packed = compression::ReadPacked(object, stream);
      });
    if (!present) {
      read(deserializer);
      return;
    }
    const auto raw = compression::Decompress(packed);
    duckdb::MemoryStream unpacked{raw.get(), packed.frames.raw_bytes};
    duckdb::BinaryDeserializer inner{unpacked};
    inner.Begin();
    read(inner);
    inner.End();
  });
}

void CheckSize(const duckdb::InputFile& file, std::string_view name,
               uint64_t size) {
  if (file.GetSize() != size) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INDEX_CORRUPTED),
      ERR_MSG("index file '", name, "' is ", file.GetSize(),
              " bytes, but its segment recorded it as ", size, " bytes"));
  }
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

void LazyOutput::Reset() noexcept {
  _out.reset();
  write_offset = 0;
}

void LazyOutput::Overflow(duckdb::const_data_ptr_t buffer,
                          duckdb::idx_t write_size) {
  auto& out = Get();
  out.WriteData(buffer, write_size);
  write_offset = out.Position();
}

}  // namespace irs::format_utils
