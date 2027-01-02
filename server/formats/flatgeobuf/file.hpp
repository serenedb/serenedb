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
#include <span>
#include <string>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "server/formats/flatgeobuf/layout.hpp"

namespace irs::flatgeobuf {

struct FeatureBytes {
  uint64_t row;
  uint64_t offset;
  uint64_t size;
};

struct FeatureBlock {
  void Clear() noexcept {
    bytes.clear();
    features.clear();
  }

  std::span<const std::byte> operator[](size_t at) const noexcept {
    const auto& feature = features[at];
    return std::span{bytes}.subspan(feature.offset, feature.size);
  }

  ScratchVector<std::byte> bytes;
  std::vector<FeatureBytes> features;
};

class File {
 public:
  File(duckdb::FileSystem& fs, const duckdb::OpenFileInfo& file);

  const std::string& Path() const noexcept { return _path; }
  const Header& GetHeader() const noexcept { return _header; }
  const TreeLayout& Tree() const noexcept { return _tree; }
  bool HasTree() const noexcept { return _tree.Count() != 0; }

  void ReadNodes(uint64_t first, uint64_t count,
                 ScratchVector<std::byte>& out) const;

  uint64_t ReadRows(uint64_t first, uint64_t count, FeatureBlock& block);
  size_t ReadRows(std::span<const int64_t> ascending, FeatureBlock& block,
                  std::vector<uint32_t>& existing);

  bool ReadNext(FeatureBlock& block);
  double Progress() const;

 private:
  template<typename... Parts>
  [[noreturn]] void Fail(const Parts&... parts) const;

  void Read(uint64_t offset, uint64_t size, std::byte* out) const;
  uint64_t CountRows();
  void FindOffsets() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock);
  void FindPlaces(uint64_t first, uint64_t count,
                  std::vector<uint64_t>& places);
  void ReadPlaces(uint64_t begin, uint64_t end, size_t known,
                  FeatureBlock& block) const;

  std::string _path;
  std::unique_ptr<duckdb::FileHandle> _file;
  Header _header;
  TreeLayout _tree;
  uint64_t _size = 0;
  uint64_t _tree_start = 0;
  uint64_t _start = 0;
  mutable absl::Mutex _lock;
  uint64_t _next ABSL_GUARDED_BY(_lock) = 0;
  uint64_t _next_row ABSL_GUARDED_BY(_lock) = 0;
  std::vector<uint64_t> _offsets ABSL_GUARDED_BY(_lock);
};

}  // namespace irs::flatgeobuf
