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
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/progress_data.hpp"
#include "server/formats/protobuf.hpp"

namespace irs::osm {
namespace {

constexpr uint32_t kLengthBytes = sizeof(uint32_t);
constexpr uint32_t kUsualHeaderBytes = 64;
constexpr uint32_t kMostHeaderBytes = 64 << 10;
constexpr uint32_t kMostBlobBytes = 32 << 20;

std::string_view TextOf(const duckdb::AllocatedData& memory) {
  return {duckdb::const_char_ptr_cast(memory.get()), memory.GetSize()};
}

}  // namespace

File::File(duckdb::ClientContext& context, const duckdb::OpenFileInfo& file)
  : _path{file.path},
    _file{duckdb::FileSystem::GetFileSystem(context).OpenFile(
      file, duckdb::FileFlags::FILE_FLAGS_READ)},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _size{_file->GetFileSize()} {
  const auto header = _size == 0 ? std::nullopt : std::optional{At(0, {})};
  if (!header || header->is_data) {
    ThrowCorrupt(_path, "it does not start with an OSMHeader");
  }
  _first = header->data + header->size;
}

std::shared_ptr<duckdb::AllocatedData> File::Read(uint64_t offset,
                                                  size_t size) const {
  auto memory =
    std::make_shared<duckdb::AllocatedData>(_allocator.Allocate(size));
  _file->Read(memory->get(), size, offset);
  return memory;
}

Blob File::At(uint64_t offset, std::string_view known) const {
  const auto left = _size - std::min(offset, _size);
  const auto length =
    known.size() < kLengthBytes ? 0 : absl::big_endian::Load32(known.data());
  const uint64_t needed =
    kLengthBytes + (length == 0 ? kUsualHeaderBytes : length);
  if (length > kMostHeaderBytes || needed > left + kUsualHeaderBytes ||
      (known.size() >= std::min(left, needed) &&
       (length == 0 || needed > left))) {
    ThrowCorrupt(_path, "it ends inside the header of a blob");
  }
  if (known.size() < needed) {
    return At(offset, TextOf(*Read(offset, std::min(left, needed))));
  }
  Blob blob{
    .offset = offset, .data = offset + needed, .size = 0, .is_data = false};
  std::string_view type;
  int64_t size = 0;
  duckdb::ProtobufReader reader{known.substr(kLengthBytes, length)};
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

PackedBlob File::Read(const Blob& blob, std::string_view known) const {
  auto memory =
    std::make_shared<duckdb::AllocatedData>(_allocator.Allocate(blob.size));
  std::memcpy(memory->get(), known.data(), known.size());
  _file->Read(memory->get() + known.size(), blob.size - known.size(),
              blob.data + known.size());
  const auto bytes = TextOf(*memory);
  return {.offset = blob.offset, .bytes = bytes, .memory = std::move(memory)};
}

std::optional<PackedBlob> File::ReadAt(uint64_t offset) const {
  constexpr uint64_t kUsualBytes = 128 << 10;
  if (offset >= _size) {
    return std::nullopt;
  }
  auto memory = Read(offset, std::min(_size - offset, kUsualBytes));
  const auto known = TextOf(*memory);
  const auto blob = At(offset, known);
  if (!blob.is_data) {
    return std::nullopt;
  }
  const auto start = blob.data - offset;
  const auto bytes =
    start < known.size() ? known.substr(start, blob.size) : std::string_view{};
  return bytes.size() == blob.size ? PackedBlob{.offset = offset,
                                                .bytes = bytes,
                                                .memory = std::move(memory)}
                                   : Read(blob, bytes);
}

std::shared_ptr<duckdb::AllocatedData> File::Unpack(
  const PackedBlob& blob, duckdb::BlockDecompressor& decompressor) const {
  duckdb::ProtobufReader reader{blob.bytes};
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
    std::memcpy(block->get(), bytes.data(), bytes.size());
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

uint64_t Blobs::WindowStart(uint64_t window) const noexcept {
  constexpr uint64_t kWindowBytes = 2 << 20;
  return std::min(_file->FirstBlob() + window * kWindowBytes, _file->Size());
}

std::optional<PackedBlob> Blobs::Claim() {
  while (true) {
    uint64_t window;
    {
      absl::MutexLock guard{_lock};
      const auto can_go_on = [&] ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock) {
        return _failed || !_ready.empty() || _searched == _claimed ||
               WindowStart(_claimed) != _file->Size();
      };
      _lock.Await(absl::Condition{&can_go_on});
      if (_failed) {
        return std::nullopt;
      }
      if (!_ready.empty()) {
        auto blob = std::move(_ready.front());
        _ready.pop_front();
        return blob;
      }
      if (WindowStart(_claimed) == _file->Size()) {
        return std::nullopt;
      }
      window = _claimed++;
    }
    Load(window);
  }
}

void Blobs::Load(uint64_t window) {
  absl::Cleanup fail = [&] {
    absl::MutexLock guard{_lock};
    _failed = true;
  };
  const auto start = WindowStart(window);
  const std::shared_ptr<const duckdb::AllocatedData> memory =
    _file->Read(start, WindowStart(window + 1) - start);
  std::optional<Blob> cut;
  FindBlobs(window, start, memory, cut);
  if (cut) {
    const auto known =
      TextOf(*memory).substr(std::min(cut->data - start, memory->GetSize()));
    auto blob = _file->Read(*cut, known);
    absl::MutexLock guard{_lock};
    _ready.push_back(std::move(blob));
  }
  std::move(fail).Cancel();
}

void Blobs::FindBlobs(
  uint64_t window, uint64_t start,
  const std::shared_ptr<const duckdb::AllocatedData>& memory,
  std::optional<Blob>& cut) {
  const auto bytes = TextOf(*memory);
  const auto end = start + bytes.size();
  absl::MutexLock guard{_lock};
  const auto is_next = [&] ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock) {
    return _failed || _searched == window;
  };
  _lock.Await(absl::Condition{&is_next});
  while (!_failed && _next < end) {
    const auto blob = _file->At(_next, bytes.substr(_next - start));
    _next = blob.data + blob.size;
    if (!blob.is_data) {
      continue;
    }
    if (_next > end) {
      cut = blob;
      break;
    }
    _ready.push_back({.offset = blob.offset,
                      .bytes = bytes.substr(blob.data - start, blob.size),
                      .memory = memory});
  }
  ++_searched;
}

double Blobs::Progress() const {
  absl::MutexLock lock{_lock};
  return duckdb::Percent(_next, _file->Size());
}

}  // namespace irs::osm
