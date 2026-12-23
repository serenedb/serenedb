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

#include <absl/base/internal/endian.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/file_system.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/default_init_allocator.hpp"

namespace irs::shapefile {

enum class ShapeType : int32_t {
  Null = 0,
  Point = 1,
  PolyLine = 3,
  Polygon = 5,
  MultiPoint = 8,
  PointZ = 11,
  PolyLineZ = 13,
  PolygonZ = 15,
  MultiPointZ = 18,
  PointM = 21,
  PolyLineM = 23,
  PolygonM = 25,
  MultiPointM = 28,
  MultiPatch = 31,
};

struct Shape {
  const std::byte* parts;
  const std::byte* points;
  uint32_t part_count;
  uint32_t point_count;
  ShapeType type;
};

inline uint32_t PartStart(const Shape& shape, uint32_t part) noexcept {
  return absl::little_endian::Load32(shape.parts + part * sizeof(uint32_t));
}

inline double PointX(const Shape& shape, uint32_t point) noexcept {
  return absl::little_endian::Load<double>(shape.points +
                                           point * 2 * sizeof(double));
}

inline double PointY(const Shape& shape, uint32_t point) noexcept {
  return absl::little_endian::Load<double>(
    shape.points + point * 2 * sizeof(double) + sizeof(double));
}

constexpr bool Readable(ShapeType type) noexcept {
  switch (type) {
    case ShapeType::Null:
    case ShapeType::Point:
    case ShapeType::PolyLine:
    case ShapeType::Polygon:
    case ShapeType::MultiPoint:
      return true;
    default:
      return false;
  }
}

[[noreturn]] void ThrowUnreadable(std::string_view path, ShapeType type);

std::string_view BasePath(std::string_view path) noexcept;

class ShpReader {
 public:
  ShpReader(duckdb::FileSystem& fs, std::string_view path,
            const duckdb::FileCompressionType& compression =
              duckdb::FileCompressionType::AUTO_DETECT);

  ShapeType Type() const noexcept { return _type; }
  uint32_t Count() const noexcept { return _count; }
  const std::array<double, 4>& Min() const noexcept { return _min; }
  const std::array<double, 4>& Max() const noexcept { return _max; }

  std::span<const Shape> Read(uint32_t first, uint32_t count,
                              uint64_t max_bytes);

 private:
  struct Record {
    uint32_t offset;
    uint32_t size;
  };

  std::string _path;
  std::unique_ptr<duckdb::FileHandle> _shp;
  std::unique_ptr<duckdb::FileHandle> _shx;
  ScratchVector<std::byte> _index;
  ScratchVector<std::byte> _buffer;
  std::vector<Record> _records;
  std::vector<Shape> _shapes;
  std::array<double, 4> _min;
  std::array<double, 4> _max;
  uint64_t _shp_size;
  uint32_t _count;
  ShapeType _type;
};

enum class FieldKind : uint8_t {
  String,
  Integer,
  Double,
  Date,
  Logical,
};

struct Field {
  std::string name;
  uint32_t offset;
  uint8_t width;
  uint8_t decimals;
  char type;
  FieldKind kind;
};

class DbfReader {
 public:
  DbfReader(duckdb::FileSystem& fs, std::string_view path);

  std::span<const Field> Fields() const noexcept { return _fields; }
  uint32_t Count() const noexcept { return _count; }

  uint32_t Read(uint32_t first, uint32_t count);

  std::string_view Value(uint32_t row, const Field& field) const noexcept {
    std::string_view value{reinterpret_cast<const char*>(_buffer.data()) +
                             row * _record_size + field.offset,
                           field.width};
    value = value.substr(0, value.find('\0'));
    const auto begin = value.find_first_not_of(' ');
    if (begin == std::string_view::npos) {
      return {};
    }
    return value.substr(begin, value.find_last_not_of(' ') - begin + 1);
  }

 private:
  std::string _path;
  std::unique_ptr<duckdb::FileHandle> _file;
  std::vector<Field> _fields;
  ScratchVector<std::byte> _buffer;
  uint64_t _file_size;
  uint32_t _count;
  uint32_t _header_size;
  uint32_t _record_size;
};

}  // namespace irs::shapefile
