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

#include <absl/functional/function_ref.h>

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"

namespace irs::flatgeobuf {

enum class ShapeType : uint8_t {
  Unknown = 0,
  Point = 1,
  LineString = 2,
  Polygon = 3,
  MultiPoint = 4,
  MultiLineString = 5,
  MultiPolygon = 6,
  GeometryCollection = 7,
};

enum class ColumnType : uint8_t {
  Byte,
  UByte,
  Bool,
  Short,
  UShort,
  Int,
  UInt,
  Long,
  ULong,
  Float,
  Double,
  String,
  Json,
  DateTime,
  Binary,
};

enum class HeaderField : uint8_t {
  Name = 0,
  Envelope = 1,
  Type = 2,
  HasZ = 3,
  HasM = 4,
  Columns = 7,
  Count = 8,
  NodeSize = 9,
  Crs = 10,
};

enum class ColumnField : uint8_t {
  Name = 0,
  Type = 1,
  Precision = 5,
  Scale = 6,
};

enum class CrsField : uint8_t {
  Organization = 0,
  Code = 1,
  Wkt = 4,
};

enum class FeatureField : uint8_t {
  Geometry = 0,
  Properties = 1,
};

enum class GeometryField : uint8_t {
  Ends = 0,
  Xy = 1,
  Z = 2,
  M = 3,
  Type = 6,
  Parts = 7,
};

inline constexpr std::array<uint8_t, 8> kMagic{'f', 'g', 'b', 3,
                                               'f', 'g', 'b', 1};
inline constexpr uint16_t kNodeSize = 16;

struct Column {
  std::string name;
  ColumnType type = ColumnType::String;
  int32_t precision = -1;
  int32_t scale = -1;
};

using Bounds = std::array<double, 4>;

struct Header {
  std::string name;
  std::optional<Bounds> bounds;
  ShapeType type = ShapeType::Unknown;
  bool has_z = false;
  bool has_m = false;
  uint16_t node_size = 0;
  uint32_t srid = 0;
  std::string wkt;
  uint64_t count = 0;
  std::vector<Column> columns;
};

Header ReadHeader(std::span<const std::byte> bytes);

std::string WriteHeader(const Header& header);

duckdb::LogicalType TypeOf(const Column& column);

duckdb::LogicalType GeometryOf(const Header& header);

struct Node {
  uint64_t offset = 0;
  std::array<double, 2> low;
  std::array<double, 2> high;
};

class TreeLayout {
 public:
  struct Level {
    uint64_t first;
    uint64_t count;
  };

  TreeLayout() = default;
  TreeLayout(uint64_t count, uint16_t node_size);

  uint64_t Count() const noexcept {
    return _levels.empty() ? 0 : _levels[0].first + _levels[0].count;
  }
  uint64_t Bytes() const noexcept { return Count() * kNodeBytes; }
  std::span<const Level> LevelsFromLeaves() const noexcept { return _levels; }
  uint16_t NodeSize() const noexcept { return _node_size; }

  static constexpr uint64_t kNodeBytes = 5 * sizeof(double);

 private:
  std::vector<Level> _levels;
  uint16_t _node_size = 0;
};

Node ReadNode(const std::byte* bytes) noexcept;

void WriteTree(const TreeLayout& layout, std::span<const Node> leaves,
               absl::FunctionRef<void(std::string_view)> write);

}  // namespace irs::flatgeobuf
