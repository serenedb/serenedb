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
#include <duckdb_versions/storage_version.hpp>
#include <string>
#include <vector>

#include "iresearch/utils/string.hpp"

namespace irs {

inline constexpr uint8_t kColFile = 1 << 0;
inline constexpr uint8_t kIdxFile = 1 << 1;
inline constexpr uint8_t kDocFile = 1 << 2;
inline constexpr uint8_t kPosFile = 1 << 3;
inline constexpr uint8_t kPayFile = 1 << 4;
inline constexpr uint8_t kNrmFile = 1 << 5;
inline constexpr uint8_t kColPart = 1 << 6;
inline constexpr uint8_t kIdxPart = 1 << 7;
inline constexpr size_t kFileKinds = 8;

inline constexpr uint8_t kPartFiles = kColPart | kIdxPart;
inline constexpr std::string_view kPartExt = "0";
inline constexpr uint64_t kStreamAlignment = 4096;
inline constexpr uint8_t kColumnFiles = kColFile | kColPart;
inline constexpr uint8_t kIndexFiles =
  kIdxFile | kDocFile | kPosFile | kPayFile | kNrmFile | kIdxPart;

constexpr size_t KindIndex(uint8_t kind) noexcept {
  return static_cast<size_t>(std::countr_zero(kind));
}

struct FileSizes {
  bool operator==(const FileSizes&) const = default;

  uint64_t file = 0;
  uint32_t footer = 0;
};

using SegmentFileSizes = std::array<FileSizes, kFileKinds>;

struct StreamRange {
  bool operator==(const StreamRange&) const = default;

  uint64_t offset = 0;
  uint64_t size = 0;
};

using SegmentStreams = std::array<StreamRange, kFileKinds>;

struct AttachedFile {
  bool operator==(const AttachedFile&) const = default;

  uint64_t number = 0;
  FileSizes sizes;
  duckdb::StorageVersion version = duckdb::StorageVersion::INVALID;
};

inline constexpr size_t kMaxAttachedFiles = 8;

struct SegmentFiles {
  bool operator==(const SegmentFiles&) const = default;

  uint64_t Id() const noexcept {
    auto id = std::max(columns, index);
    for (const auto& file : attached) {
      id = std::max(id, file.number);
    }
    return id;
  }

  uint64_t columns = 0;
  uint64_t index = 0;
  duckdb::StorageVersion columns_version = duckdb::StorageVersion::INVALID;
  duckdb::StorageVersion index_version = duckdb::StorageVersion::INVALID;
  uint8_t kinds = 0;
  SegmentFileSizes sizes;
  std::vector<AttachedFile> attached;
};

constexpr bool SharesPartFile(const SegmentFiles& files) noexcept {
  return (files.kinds & kPartFiles) == kPartFiles &&
         files.columns == files.index;
}

uint64_t SegmentBytes(const SegmentFiles& files) noexcept;

std::vector<std::string> SegmentFileNames(std::string_view segment,
                                          uint8_t kinds);

std::vector<std::string> SegmentFileNames(const SegmentFiles& files);

std::string FileName(uint64_t id);

std::string FileName(std::string_view name, std::string_view ext);

std::string FileName(std::string_view name, uint8_t kind);

bool ParseSegmentId(std::string_view name, uint64_t& id) noexcept;

}  // namespace irs
