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

#include "server/formats/osm/file.hpp"

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/progress_data.hpp"
#include "server/formats/protobuf.hpp"

namespace irs::osm {
namespace {

constexpr uint32_t kMostHeaderBytes = 64 << 10;
constexpr uint32_t kMostBlobBytes = 32 << 20;

}  // namespace

File::File(duckdb::ClientContext& context, const duckdb::OpenFileInfo& file)
  : _path{file.path},
    _file{duckdb::FileSystem::GetFileSystem(context).OpenFile(
      file, duckdb::FileFlags::FILE_FLAGS_READ)},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _size{_file->GetFileSize()} {
  const auto header = At(0);
  if (!header || header->is_data) {
    ThrowCorrupt(_path, "it does not start with an OSMHeader");
  }
  _first = header->data + header->size;
}

std::optional<Blob> File::At(uint64_t offset) const {
  if (offset >= _size) {
    return std::nullopt;
  }
  constexpr uint32_t kLengthBytes = sizeof(uint32_t);
  constexpr uint32_t kUsualHeaderBytes = 64;
  std::array<char, kLengthBytes + kUsualHeaderBytes> start;
  const auto known =
    static_cast<uint32_t>(std::min<uint64_t>(start.size(), _size - offset));
  _file->Read(start.data(), known, offset);
  const auto length =
    known < kLengthBytes ? 0 : absl::big_endian::Load32(start.data());
  if (length == 0 || length > kMostHeaderBytes ||
      length > _size - offset - kLengthBytes) {
    ThrowCorrupt(_path, "it ends inside the header of a blob");
  }
  std::string rest;
  std::string_view header{start.data() + kLengthBytes, length};
  if (length > known - kLengthBytes) {
    rest.resize_and_overwrite(length, [&](char* data, size_t size) {
      _file->Read(data, size, offset + kLengthBytes);
      return size;
    });
    header = rest;
  }
  Blob blob{.offset = offset,
            .data = offset + kLengthBytes + length,
            .size = 0,
            .is_data = false};
  std::string_view type;
  int64_t size = 0;
  duckdb::ProtobufReader reader{header};
  while (reader.Next()) {
    switch (reader.Tag()) {
      case 1:
        type = reader.ReadView();
        break;
      case 3:
        size = reader.ReadInt32();
        break;
      default:
        reader.Skip();
    }
  }
  if (size <= 0 || static_cast<uint64_t>(size) > _size - blob.data) {
    ThrowCorrupt(_path, "it ends inside a blob");
  }
  blob.size = static_cast<uint32_t>(size);
  blob.is_data = type == "OSMData";
  return blob;
}

std::shared_ptr<duckdb::AllocatedData> File::Read(
  const Blob& blob, duckdb::BlockDecompressor& decompressor) const {
  auto packed = _allocator.Allocate(blob.size);
  _file->Read(packed.get(), blob.size, blob.data);
  duckdb::ProtobufReader reader{duckdb::const_char_ptr_cast(packed.get()),
                                blob.size};
  std::string_view bytes;
  std::optional<duckdb::BlockCodec> codec;
  int64_t raw_size = 0;
  bool is_raw = false;
  while (reader.Next()) {
    switch (reader.Tag()) {
      case 1:
        bytes = reader.ReadView();
        is_raw = true;
        break;
      case 2:
        raw_size = reader.ReadInt32();
        break;
      case 3:
        bytes = reader.ReadView();
        codec = duckdb::BlockCodec::ZLIB;
        break;
      case 6:
        bytes = reader.ReadView();
        codec = duckdb::BlockCodec::LZ4;
        break;
      case 7:
        bytes = reader.ReadView();
        codec = duckdb::BlockCodec::ZSTD;
        break;
      case 4:
      case 5:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("OSM file \"", _path, "\" is compressed with ",
                                reader.Tag() == 4 ? "LZMA" : "bzip2",
                                ", which is not supported"));
      default:
        reader.Skip();
    }
  }
  if (is_raw) {
    raw_size = static_cast<int64_t>(bytes.size());
  } else if (!codec) {
    ThrowCorrupt(_path, "a blob has no data");
  } else if (raw_size <= 0 || raw_size > kMostBlobBytes) {
    ThrowCorrupt(_path, "a blob claims ", raw_size, " bytes");
  }
  auto block = std::make_shared<duckdb::AllocatedData>(
    _allocator.Allocate(static_cast<size_t>(raw_size)));
  if (is_raw) {
    std::copy(bytes.begin(), bytes.end(), duckdb::char_ptr_cast(block->get()));
    return block;
  }
  std::string error;
  if (!decompressor.TryDecompress(
        *codec, duckdb::const_data_ptr_cast(bytes.data()), bytes.size(),
        block->get(), static_cast<size_t>(raw_size), error)) {
    ThrowCorrupt(_path, error);
  }
  return block;
}

std::optional<Blob> Blobs::Claim() {
  absl::MutexLock lock{_lock};
  while (const auto blob = _file->At(_next)) {
    _next = blob->data + blob->size;
    if (blob->is_data) {
      return blob;
    }
  }
  return std::nullopt;
}

double Blobs::Progress() const {
  absl::MutexLock lock{_lock};
  return duckdb::Percent(_next, _file->Size());
}

}  // namespace irs::osm
