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

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "server/formats/protobuf.hpp"

namespace irs::osm {

enum class Kind : uint8_t {
  Node,
  Way,
  Relation,
};

enum class InfoField : uint8_t {
  Version,
  Timestamp,
  Changeset,
  Uid,
  User,
};

inline constexpr size_t kInfoFields = 5;

using Info = std::array<std::optional<int64_t>, kInfoFields>;

struct Element {
  int64_t id = 0;
  std::optional<int64_t> latitude;
  std::optional<int64_t> longitude;
  duckdb::ProtobufReader::PackedUint32 keys;
  duckdb::ProtobufReader::PackedUint32 values;
  duckdb::ProtobufReader::PackedSint64 refs;
  duckdb::ProtobufReader::PackedInt32 roles;
  duckdb::ProtobufReader::PackedInt32 types;
  Info info;
};

struct TagRange {
  uint32_t first;
  uint32_t count;
};

class DenseNodes {
 public:
  DenseNodes(std::string_view message, std::string_view path);

  uint32_t Count() const noexcept { return _count; }

  std::span<const int64_t> Ids() { return Deltas(_ids, _packed_ids, "ids"); }
  std::span<const int64_t> Latitudes() {
    return Deltas(_latitudes, _packed_latitudes, "latitudes");
  }
  std::span<const int64_t> Longitudes() {
    return Deltas(_longitudes, _packed_longitudes, "longitudes");
  }

  std::span<const uint32_t> Tags() const noexcept { return _tags; }
  std::span<const TagRange> TagRanges();

  std::span<const int64_t> Infos(InfoField field);

 private:
  struct InfoValues {
    std::string_view packed;
    std::vector<int64_t> values;
  };

  std::span<const int64_t> Deltas(
    std::vector<int64_t>& values,
    const duckdb::ProtobufReader::PackedSint64& packed, const char* what);

  std::string_view _path;
  std::string_view _info;
  duckdb::ProtobufReader::PackedSint64 _packed_ids;
  duckdb::ProtobufReader::PackedSint64 _packed_latitudes;
  duckdb::ProtobufReader::PackedSint64 _packed_longitudes;
  duckdb::ProtobufReader::PackedUint32 _packed_tags;
  uint32_t _count = 0;
  std::vector<int64_t> _ids;
  std::vector<int64_t> _latitudes;
  std::vector<int64_t> _longitudes;
  std::vector<uint32_t> _tags;
  std::vector<TagRange> _ranges;
  std::array<InfoValues, kInfoFields> _infos;
};

struct Group {
  Kind kind;
  bool is_dense;
  uint32_t first;
  uint32_t count;
};

class Block {
 public:
  Block(std::shared_ptr<duckdb::AllocatedData> bytes, std::string_view path);

  const std::shared_ptr<duckdb::AllocatedData>& Bytes() const noexcept {
    return _bytes;
  }

  std::span<const Group> Groups() const noexcept { return _groups; }
  std::span<const std::string_view> ElementsOf(
    const Group& group) const noexcept {
    return std::span{_elements}.subspan(group.first, group.count);
  }

  Element Parse(Kind kind, std::string_view message) const;

  std::string_view Text(uint32_t index);
  double Degrees(int64_t offset, int64_t value) const noexcept;
  double Latitude(int64_t value) const noexcept {
    return Degrees(_latitude_offset, value);
  }
  double Longitude(int64_t value) const noexcept {
    return Degrees(_longitude_offset, value);
  }
  int64_t Microseconds(int64_t timestamp) const noexcept {
    return timestamp * _date_granularity * 1000;
  }

 private:
  void CollectStrings();

  std::shared_ptr<duckdb::AllocatedData> _bytes;
  std::string_view _path;
  std::string_view _string_table;
  std::vector<std::string_view> _strings;
  std::vector<std::string_view> _elements;
  std::vector<Group> _groups;
  int32_t _granularity = 100;
  int32_t _date_granularity = 1000;
  int64_t _latitude_offset = 0;
  int64_t _longitude_offset = 0;
};

}  // namespace irs::osm
