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

#include <compare>
#include <cstdint>
#include <duckdb_versions/storage_version.hpp>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types.hpp"

namespace irs {

enum class StreamKind : uint8_t {
  Col,
  Nrm,
  Vec,
  Doc,
  Pos,
  Pay,
  Terms,
};

inline constexpr size_t kStreamKinds = 7;

constexpr bool PerField(StreamKind kind) noexcept {
  return kind >= StreamKind::Vec;
}

struct StreamKey {
  auto operator<=>(const StreamKey&) const = default;

  StreamKind kind = StreamKind::Col;
  field_id field = std::numeric_limits<field_id>::max();
};

inline constexpr uint64_t kChunkBytes = 128 * 1024;
inline constexpr uint64_t kChunkAlignment = 4096;

struct StreamChunks {
  bool operator==(const StreamChunks&) const = default;

  StreamKey key;
  uint64_t size = 0;
  std::vector<uint64_t> chunks;
};

struct FileSizes {
  bool operator==(const FileSizes&) const = default;

  uint64_t file = 0;
  uint32_t footer = 0;
};

struct SegmentFile {
  bool operator==(const SegmentFile&) const = default;

  uint64_t number = 0;
  FileSizes sizes;
  uint64_t dead = 0;
  duckdb::StorageVersion version = duckdb::StorageVersion::INVALID;
};

struct SegmentFiles {
  bool operator==(const SegmentFiles&) const = default;

  uint64_t Id() const noexcept { return id; }
  uint64_t LastNumber() const noexcept {
    return files.empty() ? 0 : files.back().number;
  }
  size_t Attachments() const noexcept {
    return files.empty() ? 0 : files.size() - 1;
  }

  uint64_t id = 0;
  std::vector<SegmentFile> files;
};

uint64_t SegmentBytes(const SegmentFiles& files) noexcept;

uint64_t DeadBytes(const SegmentFiles& files) noexcept;

std::vector<std::string> SegmentFileNames(const SegmentFiles& files);

std::string FileName(uint64_t id);

std::string FileName(uint64_t id, uint64_t number);

std::string FileName(std::string_view name, std::string_view ext);

bool ParseSegmentId(std::string_view name, uint64_t& id) noexcept;

bool ParseSegmentFile(std::string_view name, uint64_t& id,
                      uint64_t& number) noexcept;

}  // namespace irs
