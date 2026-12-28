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

#pragma once

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>

#include <iresearch/common/constants.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/serializer/serialization_traits.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/store/storage.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/compression.hpp"

namespace irs::format_utils {

using MetaWriter = absl::FunctionRef<void(duckdb::BinarySerializer&)>;
using MetaReader = absl::FunctionRef<void(duckdb::BinaryDeserializer&,
                                          duckdb::InputFileReader&)>;
using MetaName = absl::FunctionRef<std::string()>;

inline constexpr size_t kChecksumBytes = sizeof(uint32_t);

inline std::string_view View(const duckdb::MemoryStream& stream) noexcept {
  return {reinterpret_cast<const char*>(stream.GetData()),
          static_cast<size_t>(stream.GetPosition())};
}

inline bool InRange(uint64_t offset, uint64_t size, uint64_t end) noexcept {
  return size <= end && offset <= end - size;
}

duckdb::MemoryStream Serialized(MetaWriter write);

void PackMeta(duckdb::WriteStream& out, const duckdb::MemoryStream& object,
              compression::Method method = compression::kLz4);

void UnpackMeta(MetaName what, std::string_view meta, MetaReader read);

void SealMeta(duckdb::MemoryStream& out, MetaWriter write,
              compression::Method method = compression::kLz4);

void ReadSealed(MetaName what, std::string_view sealed, MetaReader read);

std::shared_ptr<duckdb::InputFile> OpenInput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  uint64_t size, std::string_view tag, duckdb::MappedFileAccess access);

template<typename Read>
auto ReadRange(const duckdb::InputFile& file, uint64_t offset, uint64_t size,
               Read&& read) {
  file.Prefetch(offset, size);
  absl::Cleanup evict = [&] { file.Evict(offset, size); };
  duckdb::InputFileReader in{file};
  in.Seek(offset);
  return std::forward<Read>(read)(in);
}

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(duckdb::FileSystem& fs,
                                                       std::string_view root,
                                                       std::string_view name);

std::unique_ptr<duckdb::BufferedFileWriter> PrepareOutput(FileTracker& tracker,
                                                          uint8_t kind);

std::shared_ptr<duckdb::InputFile> CloseOutput(duckdb::BufferedFileWriter& out,
                                               FileTracker& tracker,
                                               uint8_t kind);

class LazyOutput {
 public:
  explicit LazyOutput(uint8_t kind) noexcept : _kind{kind} {}

  void Prepare(FileTracker& tracker) noexcept {
    SDB_ASSERT(!_out);
    _tracker = &tracker;
  }

  bool Opened() const noexcept { return static_cast<bool>(_out); }
  uint64_t Position() const noexcept { return _out ? _out->Position() : 0; }

  duckdb::BufferedFileWriter& Get() {
    if (!_out) [[unlikely]] {
      Open();
    }
    return *_out;
  }

  std::shared_ptr<duckdb::InputFile> Close();
  void Reset() noexcept { _out.reset(); }

 private:
  void Open();

  uint8_t _kind;
  FileTracker* _tracker = nullptr;
  std::unique_ptr<duckdb::BufferedFileWriter> _out;
};

}  // namespace irs::format_utils
