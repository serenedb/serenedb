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

#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <span>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/tracked.hpp"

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

using TrackedFileWriter = TrackedOf<duckdb::BufferedFileWriter>;

}  // namespace

duckdb::MemoryStream Serialized(MetaWriter write,
                                TrackedAllocator<> allocator) {
  duckdb::MemoryStream raw{allocator};
  WriteMeta(raw, write);
  return raw;
}

void PackMeta(duckdb::WriteStream& out, const duckdb::MemoryStream& object,
              TrackedAllocator<> alloc) {
  const auto plain = [&] {
    out.WriteData(object.GetData(), object.GetPosition());
  };
  SDB_IF_FAILURE("irs::MetaUnpacked") {
    plain();
    return;
  }
  const auto packed = compression::Compress(
    compression::kLz4, {object.GetData(), object.GetPosition()}, alloc);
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

void UnpackMeta(MetaName what, std::string_view meta, TrackedAllocator<> alloc,
                MetaReader read) {
  duckdb::InputFileReader stream{std::span{
    reinterpret_cast<const duckdb::data_t*>(meta.data()), meta.size()}};
  try {
    ReadMeta(stream, [&](duckdb::BinaryDeserializer& deserializer,
                         duckdb::InputFileReader& in) {
      ArenaAllocator sizes{alloc, compression::kSizeChunks};
      compression::Packed packed;
      const auto present = deserializer.ReadOptionalObject(
        kMetaFieldPacked, "packed", [&](duckdb::BinaryDeserializer& object) {
          packed = compression::ReadPacked(object, in, sizes);
        });
      if (!present) {
        read(deserializer, in);
        return;
      }
      const auto size = packed.frames.raw_bytes;
      const auto raw = MakeTrackedUniqueForOverwrite<byte_type[]>(alloc, size);
      compression::Decompress(packed.frames, packed.stored, {raw.get(), size},
                              alloc);
      duckdb::InputFileReader unpacked{
        std::span{reinterpret_cast<const duckdb::data_t*>(raw.get()),
                  static_cast<size_t>(size)}};
      ReadMeta(unpacked, read);
    });
  } catch (const duckdb::SerializationException& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(what(), " cannot be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; it was written by a newer release of SereneDB"));
  }
}

std::shared_ptr<duckdb::InputFile> OpenInput(duckdb::FileSystem& fs,
                                             std::string_view root,
                                             std::string_view name,
                                             uint64_t size,
                                             duckdb::MappedFileAccess access) {
  if (size == 0) {
    return nullptr;
  }
  auto file = fs.OpenInputFile(fs.JoinPath(root, name), access);
  CheckSize(*file, name, size);
  return file;
}

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  TrackedAllocator<> alloc) {
  auto path = fs.JoinPath(root, name);
  auto writer = fs.OpenFileWriter(path);
  return std::unique_ptr<duckdb::BufferedFileWriter>{
    new (alloc) TrackedFileWriter(fs, std::move(path), std::move(writer))};
}

std::unique_ptr<duckdb::BufferedFileWriter> PrepareOutput(
  FileTracker& tracker, uint8_t kind, TrackedAllocator<> alloc) {
  auto out = OpenOutput(tracker.Fs(), tracker.Root(),
                        FileName(tracker.Name(), kind), alloc);
  tracker.Add(kind);
  return out;
}

std::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out) {
  out.Close();
  return out.fs.OpenInputFile(out.path, duckdb::MappedFileAccess::RANDOM);
}

std::shared_ptr<duckdb::InputFile> CloseOutput(duckdb::BufferedFileWriter& out,
                                               FileTracker& tracker,
                                               uint8_t kind) {
  SDB_ASSERT(out.Position() != 0);
  tracker.Closed(kind, out.Position());
  return CloseOutput(out);
}

void LazyOutput::Open() {
  SDB_ASSERT(_tracker);
  _out = PrepareOutput(*_tracker, _kind, _alloc);
}

std::shared_ptr<duckdb::InputFile> LazyOutput::Close() {
  SDB_ASSERT(_out);
  auto file = CloseOutput(*_out, *_tracker, _kind);
  _out.reset();
  return file;
}

}  // namespace irs::format_utils
