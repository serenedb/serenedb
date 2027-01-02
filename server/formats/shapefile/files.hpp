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
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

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
};

constexpr bool HasZ(ShapeType type) noexcept {
  return type >= ShapeType::PointZ && type <= ShapeType::MultiPointZ;
}

constexpr bool HasM(ShapeType type) noexcept {
  return type >= ShapeType::PointZ && type <= ShapeType::MultiPointM;
}

constexpr ShapeType WithoutAxes(ShapeType type) noexcept {
  const auto axes = HasZ(type) ? 10 : HasM(type) ? 20 : 0;
  return static_cast<ShapeType>(static_cast<int32_t>(type) - axes);
}

struct Shape {
  const std::byte* parts = nullptr;
  const std::byte* points = nullptr;
  const std::byte* heights = nullptr;
  const std::byte* measures = nullptr;
  uint32_t part_count = 0;
  uint32_t point_count = 0;
  ShapeType type = ShapeType::Null;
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

inline double PointZ(const Shape& shape, uint32_t point) noexcept {
  return absl::little_endian::Load<double>(shape.heights +
                                           point * sizeof(double));
}

inline double PointM(const Shape& shape, uint32_t point) noexcept {
  constexpr double kNoMeasure = -1e38;
  const auto measure =
    absl::little_endian::Load<double>(shape.measures + point * sizeof(double));
  return measure > kNoMeasure ? measure
                              : std::numeric_limits<double>::quiet_NaN();
}

std::string_view BasePath(std::string_view path) noexcept;

std::string ReadSibling(duckdb::FileSystem& fs, std::string_view path,
                        std::string_view extension);

struct ShapeRecord {
  uint64_t offset;
  uint32_t size;
};

struct ShapeBuffer {
  ScratchVector<std::byte> index;
  ScratchVector<std::byte> bytes;
  std::vector<ShapeRecord> records;
  std::vector<Shape> shapes;
};

class ShpFile {
 public:
  ShpFile(duckdb::FileSystem& fs, const duckdb::OpenFileInfo& file);

  const std::string& Path() const noexcept { return _path; }
  ShapeType Type() const noexcept { return _type; }
  uint32_t Count() const noexcept { return _count; }
  const std::array<double, 4>& Min() const noexcept { return _min; }
  const std::array<double, 4>& Max() const noexcept { return _max; }

  void Locate(uint32_t first, uint32_t count, uint64_t most_bytes,
              ShapeBuffer& buffer) const;

  void Read(uint32_t first, std::span<const uint32_t> rows,
            ShapeBuffer& buffer) const;

 private:
  std::string _path;
  std::unique_ptr<duckdb::FileHandle> _shp;
  std::unique_ptr<duckdb::FileHandle> _shx;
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

class DbfFile {
 public:
  DbfFile(duckdb::FileSystem& fs, std::string_view path);

  static constexpr char kDeleted = '*';

  std::span<const Field> Fields() const noexcept { return _fields; }
  uint32_t Count() const noexcept { return _count; }

  uint32_t Read(uint32_t first, uint32_t count,
                ScratchVector<std::byte>& buffer) const;

  bool IsDeleted(const ScratchVector<std::byte>& buffer,
                 uint32_t row) const noexcept {
    return static_cast<char>(buffer[size_t{row} * _record_size]) == kDeleted;
  }

  std::string_view Value(const ScratchVector<std::byte>& buffer, uint32_t row,
                         const Field& field) const noexcept {
    std::string_view value{reinterpret_cast<const char*>(buffer.data()) +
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
  uint64_t _file_size = 0;
  uint32_t _count = 0;
  uint32_t _header_size = 0;
  uint32_t _record_size = 0;
};

}  // namespace irs::shapefile
