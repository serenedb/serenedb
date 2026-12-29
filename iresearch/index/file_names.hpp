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
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/serializer/serialization_traits.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

inline constexpr uint8_t kSegFile = 1 << 0;
inline constexpr uint8_t kColFile = 1 << 1;
inline constexpr uint8_t kIdxFile = 1 << 2;
inline constexpr uint8_t kDocFile = 1 << 3;
inline constexpr uint8_t kPosFile = 1 << 4;
inline constexpr uint8_t kPayFile = 1 << 5;
inline constexpr uint8_t kNrmFile = 1 << 6;
inline constexpr size_t kFileKinds = 7;

inline constexpr uint8_t kColumnFiles = kColFile;
inline constexpr uint8_t kIndexFiles =
  kIdxFile | kDocFile | kPosFile | kPayFile | kNrmFile;
inline constexpr std::array<uint8_t, 3> kFileParts{kSegFile, kColumnFiles,
                                                   kIndexFiles};

inline constexpr duckdb::field_id_t kSegColumns = 0;
inline constexpr duckdb::field_id_t kSegRowGroupStarts = 1;
inline constexpr duckdb::field_id_t kSegTerms = 2;
inline constexpr duckdb::field_id_t kSegNorms = 3;
inline constexpr duckdb::field_id_t kSegHnsw = 4;
inline constexpr duckdb::field_id_t kSegIvf = 5;

constexpr size_t KindIndex(uint8_t kind) noexcept {
  return static_cast<size_t>(std::countr_zero(kind));
}

constexpr uint8_t LowestKind(uint8_t kinds) noexcept {
  return static_cast<uint8_t>(1U << std::countr_zero(kinds));
}

using SegmentFileSizes = std::array<uint64_t, kFileKinds>;
using SegmentFileIds = std::array<uint64_t, kFileKinds>;
using SegmentFileTags = std::array<std::string, kFileKinds>;

struct SegmentFiles {
  bool operator==(const SegmentFiles&) const = default;

  uint64_t Size(uint8_t kind) const noexcept { return sizes[KindIndex(kind)]; }
  uint64_t Id(uint8_t kind) const noexcept { return ids[KindIndex(kind)]; }
  const std::string& Tag(uint8_t kind) const noexcept {
    return tags[KindIndex(kind)];
  }
  void Add(uint8_t kind, uint64_t file, uint64_t size, std::string tag) {
    kinds |= kind;
    ids[KindIndex(kind)] = file;
    sizes[KindIndex(kind)] = size;
    tags[KindIndex(kind)] = std::move(tag);
  }

  uint64_t id = 0;
  uint8_t kinds = 0;
  SegmentFileIds ids{};
  SegmentFileSizes sizes{};
  SegmentFileTags tags{};
};

uint64_t SegmentBytes(const SegmentFileSizes& files) noexcept;

std::vector<std::string> SegmentFileNames(std::string_view segment,
                                          uint8_t kinds);

std::vector<std::string> SegmentFileNames(const SegmentFiles& files);

using FileKinds = containers::FlatHashMap<uint64_t, uint8_t>;

void AddFileKinds(const SegmentFiles& files, FileKinds& kinds);

class ChangedFiles {
 public:
  void Drop(const SegmentFiles& files);
  void Add(const SegmentFiles& files) noexcept;
  uint64_t Bytes() const noexcept {
    return std::max(_added_bytes, _dropped_bytes);
  }

 private:
  FileKinds _dropped;
  uint64_t _added_bytes = 0;
  uint64_t _dropped_bytes = 0;
};

std::string FileName(uint64_t id);

std::string FileName(std::string_view name, std::string_view ext);

std::string FileName(std::string_view name, uint8_t kind);

bool ParseSegmentId(std::string_view name, uint64_t& id) noexcept;

std::optional<uint8_t> ParseFileKind(std::string_view name) noexcept;

}  // namespace irs
