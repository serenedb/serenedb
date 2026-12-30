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

#include "server/formats/shapefile/files.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <climits>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::shapefile {
namespace {

constexpr uint32_t kHeaderSize = 100;
constexpr uint32_t kIndexEntrySize = 8;
constexpr uint32_t kRecordHeaderSize = 8;
constexpr uint32_t kMaxRecords = 256'000'000;
constexpr uint32_t kRecountRecords = 1024 * 1024;
constexpr uint32_t kMaxPoints = 50'000'000;
constexpr uint32_t kMaxParts = 10'000'000;
constexpr uint32_t kDbfHeaderSize = 32;
constexpr uint32_t kDbfFieldSize = 32;
constexpr uint32_t kDbfNameSize = 11;
constexpr uint8_t kDbfFieldsEnd = 0x0D;

template<typename... Args>
[[noreturn]] IRS_NO_INLINE void ThrowCorrupt(std::string_view path,
                                             const Args&... what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                  ERR_MSG("corrupt shapefile \"", path, "\": ", what...));
}

std::unique_ptr<duckdb::FileHandle> TryOpenSibling(duckdb::FileSystem& fs,
                                                   std::string_view path,
                                                   std::string_view extension,
                                                   std::string& opened) {
  const auto base = BasePath(path);
  for (const bool in_capitals : {false, true}) {
    opened = in_capitals ? absl::StrCat(base, absl::AsciiStrToUpper(extension))
                         : absl::StrCat(base, extension);
    if (auto file = fs.OpenFile(
          opened, duckdb::FileFlags::FILE_FLAGS_READ |
                    duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS)) {
      return file;
    }
  }
  return nullptr;
}

std::unique_ptr<duckdb::FileHandle> OpenSibling(duckdb::FileSystem& fs,
                                                std::string_view path,
                                                std::string_view extension,
                                                std::string& opened) {
  auto file = TryOpenSibling(fs, path, extension, opened);
  if (!file) {
    const auto base = BasePath(path);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                    ERR_MSG("could not open file \"", base, extension,
                            "\" or \"", opened, "\" for reading"));
  }
  return file;
}

class ShapeParser {
 public:
  ShapeParser(const std::byte* data, uint32_t size, uint32_t record,
              std::string_view path) noexcept
    : _data{data}, _size{size}, _record{record}, _path{path} {}

  Shape Parse(ShapeType file_type) {
    Require(sizeof(int32_t));
    _shape.type = static_cast<ShapeType>(absl::little_endian::Load32(_data));
    if (_shape.type == ShapeType::Null) {
      return _shape;
    }
    if (_shape.type != file_type) {
      ThrowCorrupt(_path, "shape ", _record, " has type ",
                   static_cast<int32_t>(_shape.type), " in a file of type ",
                   static_cast<int32_t>(file_type));
    }
    switch (WithoutAxes(_shape.type)) {
      case ShapeType::Point:
        ParsePoint();
        break;
      case ShapeType::MultiPoint:
        ParsePoints();
        break;
      default:
        ParseParts();
        break;
    }
    return _shape;
  }

 private:
  void Require(uint64_t bytes) const {
    if (_size < bytes) {
      ThrowCorrupt(_path, "shape ", _record, " is ", _size, " bytes long");
    }
  }

  void ParsePoint() {
    auto end = uint64_t{4} + 2 * sizeof(double);
    Require(end);
    _shape.points = _data + 4;
    _shape.point_count = 1;
    if (HasZ(_shape.type)) {
      Require(end + sizeof(double));
      _shape.heights = _data + end;
      end += sizeof(double);
    }
    if (HasM(_shape.type) && _size >= end + sizeof(double)) {
      _shape.measures = _data + end;
    }
  }

  void ParsePoints() {
    constexpr uint32_t kHeader = 40;
    Require(kHeader);
    _shape.point_count = absl::little_endian::Load32(_data + 36);
    if (_shape.point_count > kMaxPoints || _size < PointsEnd(kHeader)) {
      ThrowCorrupt(_path, "shape ", _record, " has ", _shape.point_count,
                   " points in ", _size, " bytes");
    }
    _shape.points = _data + kHeader;
    ParseAxes(PointsEnd(kHeader));
  }

  void ParseParts() {
    constexpr uint32_t kHeader = 44;
    Require(kHeader);
    _shape.part_count = absl::little_endian::Load32(_data + 36);
    _shape.point_count = absl::little_endian::Load32(_data + 40);
    const auto points =
      kHeader + uint64_t{_shape.part_count} * sizeof(uint32_t);
    if (_shape.part_count > kMaxParts || _shape.point_count > kMaxPoints ||
        _size < PointsEnd(points)) {
      ThrowCorrupt(_path, "shape ", _record, " has ", _shape.part_count,
                   " parts and ", _shape.point_count, " points in ", _size,
                   " bytes");
    }
    _shape.parts = _data + kHeader;
    _shape.points = _data + points;
    for (uint32_t part = 0; part != _shape.part_count; ++part) {
      const auto start = PartStart(_shape, part);
      if ((start != 0 && start >= _shape.point_count) ||
          (part != 0 && start <= PartStart(_shape, part - 1))) {
        ThrowCorrupt(_path, "shape ", _record, " starts part ", part,
                     " at point ", start, " of ", _shape.point_count);
      }
    }
    ParseAxes(PointsEnd(points));
  }

  uint64_t PointsEnd(uint64_t first) const noexcept {
    return first + uint64_t{_shape.point_count} * 2 * sizeof(double);
  }

  void ParseAxes(uint64_t at) {
    constexpr uint32_t kRange = 2 * sizeof(double);
    const auto bytes = kRange + uint64_t{_shape.point_count} * sizeof(double);
    if (HasZ(_shape.type)) {
      Require(at + bytes);
      _shape.heights = _data + at + kRange;
      at += bytes;
    }
    if (HasM(_shape.type) && _size >= at + bytes) {
      _shape.measures = _data + at + kRange;
    }
  }

  const std::byte* _data;
  uint32_t _size;
  uint32_t _record;
  std::string_view _path;
  Shape _shape;
};

bool IsKnown(ShapeType type) noexcept {
  switch (WithoutAxes(type)) {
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

}  // namespace

std::string_view BasePath(std::string_view path) noexcept {
  for (auto i = path.size(); i-- > 1;) {
    if (path[i] == '/' || path[i] == '\\') {
      break;
    }
    if (path[i] == '.') {
      return path.substr(0, i);
    }
  }
  return path;
}

std::string ReadSibling(duckdb::FileSystem& fs, std::string_view path,
                        std::string_view extension) {
  constexpr uint64_t kMostBytes = 1 << 16;
  std::string text;
  std::string opened;
  if (const auto file = TryOpenSibling(fs, path, extension, opened)) {
    text.resize_and_overwrite(
      std::min<uint64_t>(file->GetFileSize(), kMostBytes),
      [&](char* data, size_t size) {
        file->Read(data, size, 0);
        return size;
      });
  }
  return text;
}

ShpFile::ShpFile(duckdb::FileSystem& fs, const duckdb::OpenFileInfo& file) {
  std::string shx_path;
  if (absl::EndsWithIgnoreCase(file.path, ".shp")) {
    _path = file.path;
    _shp =
      fs.OpenFile(file, duckdb::FileFlags::FILE_FLAGS_READ |
                          duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
  }
  if (!_shp) {
    _shp = OpenSibling(fs, file.path, ".shp", _path);
  }
  _shx = OpenSibling(fs, file.path, ".shx", shx_path);
  _shp_size = _shp->GetFileSize();
  const auto shx_size = _shx->GetFileSize();
  if (_shp_size < kHeaderSize) {
    ThrowCorrupt(_path, "the .shp header is ", _shp_size, " bytes long");
  }
  std::array<std::byte, kHeaderSize> header;
  if (shx_size < kHeaderSize) {
    ThrowCorrupt(shx_path, "the .shx header is ", shx_size, " bytes long");
  }
  _shx->Read(header.data(), kHeaderSize, 0);
  if (header[0] != std::byte{0} || header[1] != std::byte{0} ||
      header[2] != std::byte{0x27} ||
      (header[3] != std::byte{0x0a} && header[3] != std::byte{0x0d})) {
    ThrowCorrupt(shx_path, "the .shx header has no file code");
  }
  const auto words = absl::big_endian::Load32(header.data() + 24) & INT_MAX;
  if (words < kHeaderSize / 2 || (words - kHeaderSize / 2) / 4 > kMaxRecords) {
    ThrowCorrupt(shx_path, "the .shx header claims ", words, " 16-bit words");
  }
  _count = (words - kHeaderSize / 2) / 4;
  if (_count >= kRecountRecords &&
      shx_size < kHeaderSize + uint64_t{_count} * kIndexEntrySize) {
    _count = static_cast<uint32_t>((shx_size - kHeaderSize) / kIndexEntrySize);
  }
  if (shx_size < kHeaderSize + uint64_t{_count} * kIndexEntrySize) {
    ThrowCorrupt(shx_path, "the .shx file is too short for its ", _count,
                 " shapes");
  }
  _type = static_cast<ShapeType>(absl::little_endian::Load32(&header[32]));
  if (!IsKnown(_type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("shapefile \"", _path, "\" has shapes of type ",
              static_cast<int32_t>(_type), ", which are not supported"));
  }
  for (size_t i = 0; i < 2; ++i) {
    _min[i] = absl::little_endian::Load<double>(header.data() + 36 + 8 * i);
    _max[i] = absl::little_endian::Load<double>(header.data() + 52 + 8 * i);
    _min[i + 2] =
      absl::little_endian::Load<double>(header.data() + 68 + 16 * i);
    _max[i + 2] =
      absl::little_endian::Load<double>(header.data() + 76 + 16 * i);
  }
}

void ShpFile::Locate(uint32_t first, uint32_t count, uint64_t most_bytes,
                     ShapeBuffer& buffer) const {
  buffer.index.resize(count * kIndexEntrySize);
  _shx->Read(buffer.index.data(), count * kIndexEntrySize,
             kHeaderSize + uint64_t{first} * kIndexEntrySize);
  buffer.records.clear();
  uint64_t total = 0;
  for (uint32_t at = 0; at != count; ++at) {
    const auto* entry = buffer.index.data() + at * kIndexEntrySize;
    const auto offset = absl::big_endian::Load32(entry);
    auto length = absl::big_endian::Load32(entry + 4);
    if (offset > INT_MAX || length > INT_MAX / 2 - 4) {
      ThrowCorrupt(_path, "the .shx file places shape ", first + at + 1,
                   " at word ", offset, " with ", length, " words");
    }
    const auto end = uint64_t{offset} * 2 + uint64_t{length} * 2;
    if (end == _shp_size && length >= kRecordHeaderSize / 2) {
      length -= kRecordHeaderSize / 2;
    }
    const auto bytes = kRecordHeaderSize + uint64_t{length} * 2;
    if (at != 0 && total + bytes > most_bytes) {
      break;
    }
    if (uint64_t{offset} * 2 + bytes > _shp_size) {
      ThrowCorrupt(_path, "shape ", first + at + 1,
                   " runs past the end of the .shp file");
    }
    total += bytes;
    buffer.records.push_back(
      {.offset = uint64_t{offset} * 2 + kRecordHeaderSize, .size = length * 2});
  }
}

void ShpFile::Read(uint32_t first, std::span<const uint32_t> rows,
                   ShapeBuffer& buffer) const {
  uint64_t total = 0;
  for (const auto row : rows) {
    total += buffer.records[row].size;
  }
  buffer.bytes.resize(total + rows.size() * kRecordHeaderSize);
  buffer.shapes.clear();
  auto* out = buffer.bytes.data();
  for (size_t run = 0; run != rows.size();) {
    const auto begin = buffer.records[rows[run]].offset;
    auto end = begin + buffer.records[rows[run]].size;
    auto next = run + 1;
    for (; next != rows.size() &&
           buffer.records[rows[next]].offset == end + kRecordHeaderSize;
         ++next) {
      end += kRecordHeaderSize + buffer.records[rows[next]].size;
    }
    _shp->Read(out, end - begin, begin);
    for (; run != next; ++run) {
      const auto& record = buffer.records[rows[run]];
      buffer.shapes.push_back(ShapeParser{out + (record.offset - begin),
                                          record.size, first + rows[run] + 1,
                                          _path}
                                .Parse(_type));
    }
    out += end - begin;
  }
}

DbfFile::DbfFile(duckdb::FileSystem& fs, std::string_view path) {
  _file = TryOpenSibling(fs, path, ".dbf", _path);
  if (!_file) {
    return;
  }
  _file_size = _file->GetFileSize();
  if (_file_size < kDbfHeaderSize) {
    ThrowCorrupt(_path, "the .dbf header is ", _file_size, " bytes long");
  }
  std::array<std::byte, kDbfHeaderSize> header;
  _file->Read(header.data(), kDbfHeaderSize, 0);
  _count = absl::little_endian::Load32(header.data() + 4) & INT_MAX;
  _header_size = absl::little_endian::Load16(header.data() + 8);
  _record_size = absl::little_endian::Load16(header.data() + 10);
  if (_record_size == 0 || _header_size < kDbfHeaderSize ||
      _header_size > _file_size) {
    ThrowCorrupt(_path, "the .dbf header claims ", _header_size,
                 " header bytes and ", _record_size, " bytes per record");
  }
  ScratchVector<std::byte> descriptors;
  descriptors.resize(_header_size - kDbfHeaderSize);
  _file->Read(descriptors.data(), descriptors.size(), kDbfHeaderSize);
  uint32_t offset = 1;
  for (size_t at = 0; at + kDbfFieldSize <= descriptors.size();
       at += kDbfFieldSize) {
    const auto* descriptor = descriptors.data() + at;
    if (std::to_integer<uint8_t>(descriptor[0]) == kDbfFieldsEnd) {
      break;
    }
    std::string_view name{reinterpret_cast<const char*>(descriptor),
                          kDbfNameSize};
    name = name.substr(0, name.find('\0'));
    while (name.size() > 1 && name.back() == ' ') {
      name.remove_suffix(1);
    }
    const auto type = static_cast<char>(descriptor[11]);
    const auto width = std::to_integer<uint8_t>(descriptor[16]);
    const auto numeric = type == 'N' || type == 'F';
    const uint8_t decimals =
      numeric ? std::to_integer<uint8_t>(descriptor[17]) : 0;
    const auto kind = [&] {
      switch (type) {
        case 'L':
          return FieldKind::Logical;
        case 'D':
          return FieldKind::Date;
        case 'N':
        case 'F':
          return decimals > 0 || width >= 10 ? FieldKind::Double
                                             : FieldKind::Integer;
        default:
          return FieldKind::String;
      }
    }();
    _fields.push_back({.name = std::string{name},
                       .offset = offset,
                       .width = width,
                       .decimals = decimals,
                       .type = type,
                       .kind = kind});
    offset += width;
  }
  if (offset > _record_size) {
    ThrowCorrupt(_path, "the .dbf fields take ", offset,
                 " bytes of a record of ", _record_size);
  }
}

uint32_t DbfFile::Read(uint32_t first, uint32_t count,
                       ScratchVector<std::byte>& buffer) const {
  if (first >= _count) {
    return 0;
  }
  count = std::min(count, _count - first);
  const auto begin = _header_size + uint64_t{first} * _record_size;
  const auto bytes = uint64_t{count} * _record_size;
  if (begin + bytes > _file_size) {
    ThrowCorrupt(
      _path, "record ",
      first + (_file_size - std::min(begin, _file_size)) / _record_size + 1,
      " runs past the end of the .dbf file");
  }
  buffer.resize(bytes);
  _file->Read(buffer.data(), bytes, begin);
  return count;
}

}  // namespace irs::shapefile
