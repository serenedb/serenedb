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
#include <string_view>

#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline constexpr uint8_t kColFile = 1 << 0;
inline constexpr uint8_t kIdxFile = 1 << 1;
inline constexpr uint8_t kDocFile = 1 << 2;
inline constexpr uint8_t kPosFile = 1 << 3;
inline constexpr uint8_t kPayFile = 1 << 4;
inline constexpr uint8_t kNrmFile = 1 << 5;
inline constexpr size_t kFileKinds = 6;

inline constexpr uint8_t kColumnFiles = kColFile;
inline constexpr uint8_t kIndexFiles =
  kIdxFile | kDocFile | kPosFile | kPayFile | kNrmFile;

constexpr size_t KindIndex(uint8_t kind) noexcept {
  return static_cast<size_t>(std::countr_zero(kind));
}

struct FileSizes {
  bool operator==(const FileSizes&) const = default;

  uint64_t file = 0;
  uint32_t footer = 0;
};

using SegmentFileSizes = std::array<FileSizes, kFileKinds>;

struct SegmentFiles {
  bool operator==(const SegmentFiles&) const = default;

  uint64_t Id() const noexcept { return std::max(columns, index); }

  uint64_t columns = 0;
  uint64_t index = 0;
  duckdb::StorageVersion columns_version = duckdb::StorageVersion::INVALID;
  duckdb::StorageVersion index_version = duckdb::StorageVersion::INVALID;
  uint8_t kinds = 0;
  SegmentFileSizes sizes;
};

uint64_t SegmentBytes(const SegmentFileSizes& files) noexcept;

void AppendSegmentFileNames(containers::TrackedStrings& names,
                            std::string_view segment, uint8_t kinds);

containers::TrackedStrings SegmentFileNames(std::string_view segment,
                                            uint8_t kinds,
                                            TrackedAllocator<> alloc);

containers::TrackedStrings SegmentFileNames(const SegmentFiles& files,
                                            TrackedAllocator<> alloc);

std::string FileName(uint64_t id);

std::string FileName(std::string_view name, std::string_view ext);

std::string FileName(std::string_view name, uint8_t kind);

bool ParseSegmentId(std::string_view name, uint64_t& id) noexcept;

}  // namespace irs
