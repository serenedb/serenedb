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

#pragma once

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace irs::osm {

template<typename... Args>
[[noreturn]] void ThrowCorrupt(std::string_view path, const Args&... what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("corrupt OSM file \"", path, "\": ", what...));
}

struct Blob {
  uint64_t offset;
  uint64_t data;
  uint32_t size;
  bool is_data;
};

class File {
 public:
  File(duckdb::ClientContext& context, const duckdb::OpenFileInfo& file);

  const std::string& Path() const noexcept { return _path; }
  uint64_t Size() const noexcept { return _size; }

  std::optional<Blob> At(uint64_t offset) const;

  uint64_t FirstBlob() const noexcept { return _first; }

  std::shared_ptr<duckdb::AllocatedData> Read(
    const Blob& blob, duckdb::BlockDecompressor& decompressor) const;

 private:
  std::string _path;
  std::unique_ptr<duckdb::FileHandle> _file;
  duckdb::Allocator& _allocator;
  uint64_t _size;
  uint64_t _first;
};

class Blobs {
 public:
  explicit Blobs(std::shared_ptr<const File> file)
    : _file{std::move(file)}, _next{_file->FirstBlob()} {}

  const File& Source() const noexcept { return *_file; }

  std::optional<Blob> Claim();
  double Progress() const;

 private:
  std::shared_ptr<const File> _file;
  mutable absl::Mutex _lock;
  uint64_t _next ABSL_GUARDED_BY(_lock);
};

}  // namespace irs::osm
