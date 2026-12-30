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

#include "server/formats/shapefile.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <climits>

#include "iresearch/io/files/file_name_extensions.hpp"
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

std::unique_ptr<duckdb::FileHandle> OpenSibling(duckdb::FileSystem& fs,
                                                std::string_view path,
                                                std::string_view lower,
                                                std::string_view upper,
                                                std::string& opened) {
  const auto base = BasePath(path);
  for (const auto extension : {lower, upper}) {
    opened = absl::StrCat(base, extension);
    if (auto file = fs.OpenFile(
          opened, duckdb::FileFlags::FILE_FLAGS_READ |
                    duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS)) {
      return file;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                  ERR_MSG("could not open file \"", base, lower, "\" or \"",
                          base, upper, "\" for reading"));
}

Shape ParseShape(const std::byte* data, uint32_t size, uint32_t record,
                 ShapeType file_type, std::string_view path) {
  if (size < sizeof(int32_t)) {
    ThrowCorrupt(path, "shape ", record, " is ", size, " bytes long");
  }
  const auto type = static_cast<ShapeType>(absl::little_endian::Load32(data));
  if (type == ShapeType::Null) {
    return {.parts = nullptr,
            .points = nullptr,
            .part_count = 0,
            .point_count = 0,
            .type = type};
  }
  if (type != file_type) {
    ThrowCorrupt(path, "shape ", record, " has type ",
                 static_cast<int32_t>(type), " in a file of type ",
                 static_cast<int32_t>(file_type));
  }
  switch (type) {
    case ShapeType::Point:
      if (size < 4 + 2 * sizeof(double)) {
        ThrowCorrupt(path, "shape ", record, " is ", size, " bytes long");
      }
      return {.parts = nullptr,
              .points = data + 4,
              .part_count = 0,
              .point_count = 1,
              .type = type};
    case ShapeType::MultiPoint: {
      if (size < 40) {
        ThrowCorrupt(path, "shape ", record, " is ", size, " bytes long");
      }
      const auto points = absl::little_endian::Load32(data + 36);
      if (points > kMaxPoints ||
          size < 40 + uint64_t{points} * 2 * sizeof(double)) {
        ThrowCorrupt(path, "shape ", record, " has ", points, " points in ",
                     size, " bytes");
      }
      return {.parts = nullptr,
              .points = data + 40,
              .part_count = 0,
              .point_count = points,
              .type = type};
    }
    case ShapeType::PolyLine:
    case ShapeType::Polygon: {
      if (size < 44) {
        ThrowCorrupt(path, "shape ", record, " is ", size, " bytes long");
      }
      const auto parts = absl::little_endian::Load32(data + 36);
      const auto points = absl::little_endian::Load32(data + 40);
      if (parts > kMaxParts || points > kMaxPoints ||
          size < 44 + uint64_t{parts} * sizeof(uint32_t) +
                   uint64_t{points} * 2 * sizeof(double)) {
        ThrowCorrupt(path, "shape ", record, " has ", parts, " parts and ",
                     points, " points in ", size, " bytes");
      }
      const Shape shape{.parts = data + 44,
                        .points = data + 44 + parts * sizeof(uint32_t),
                        .part_count = parts,
                        .point_count = points,
                        .type = type};
      for (uint32_t part = 0; part < parts; ++part) {
        const auto start = PartStart(shape, part);
        if ((start != 0 && start >= points) ||
            (part != 0 && start <= PartStart(shape, part - 1))) {
          ThrowCorrupt(path, "shape ", record, " starts part ", part,
                       " at point ", start, " of ", points);
        }
      }
      return shape;
    }
    default:
      ThrowUnreadable(path, type);
  }
}

}  // namespace

void ThrowUnreadable(std::string_view path, ShapeType type) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("shapefile \"", path, "\" has shapes of type ",
            static_cast<int32_t>(type), ", which are not supported"));
}

std::string_view BasePath(std::string_view path) noexcept {
  path = duckdb::FilePathWithoutCompression(path);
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

ShpReader::ShpReader(duckdb::FileSystem& fs, std::string_view path) {
  std::string shx_path;
  if (duckdb::FilePathWithoutCompression(path) != path) {
    _path = path;
    _shp = fs.OpenFile(_path, duckdb::FileFlags::FILE_FLAGS_READ |
                                duckdb::FileCompressionType::AUTO_DETECT);
  } else {
    _shp = OpenSibling(fs, path, ".shp", ".SHP", _path);
  }
  if (!_shp->CanSeek()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Reading a Shapefile requires a seekable file"));
  }
  _shx = OpenSibling(fs, path, ".shx", ".SHX", shx_path);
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
  _type = static_cast<ShapeType>(std::to_integer<int32_t>(header[32]));
  for (size_t i = 0; i < 2; ++i) {
    _min[i] = absl::little_endian::Load<double>(header.data() + 36 + 8 * i);
    _max[i] = absl::little_endian::Load<double>(header.data() + 52 + 8 * i);
    _min[i + 2] =
      absl::little_endian::Load<double>(header.data() + 68 + 16 * i);
    _max[i + 2] =
      absl::little_endian::Load<double>(header.data() + 76 + 16 * i);
  }
}

std::span<const Shape> ShpReader::Read(uint32_t first, uint32_t count,
                                       uint64_t max_bytes) {
  _index.resize(count * kIndexEntrySize);
  _shx->Read(_index.data(), count * kIndexEntrySize,
             kHeaderSize + uint64_t{first} * kIndexEntrySize);
  _records.clear();
  uint64_t total = 0;
  for (uint32_t i = 0; i < count; ++i) {
    const auto* entry = _index.data() + i * kIndexEntrySize;
    const auto offset = absl::big_endian::Load32(entry);
    auto length = absl::big_endian::Load32(entry + 4);
    if (offset > INT_MAX || length > INT_MAX / 2 - 4) {
      ThrowCorrupt(_path, "the .shx file places shape ", first + i + 1,
                   " at word ", offset, " with ", length, " words");
    }
    const auto end = uint64_t{offset} * 2 + uint64_t{length} * 2;
    if (end == _shp_size && length >= kRecordHeaderSize / 2) {
      length -= kRecordHeaderSize / 2;
    }
    const uint64_t bytes = kRecordHeaderSize + uint64_t{length} * 2;
    if (i != 0 && total + bytes > max_bytes) {
      break;
    }
    if (uint64_t{offset} * 2 + bytes > _shp_size) {
      ThrowCorrupt(_path, "shape ", first + i + 1,
                   " runs past the end of the .shp file");
    }
    total += bytes;
    _records.push_back({.offset = offset * 2, .size = length * 2});
  }
  _buffer.resize(total);
  uint64_t position = 0;
  for (size_t run = 0; run < _records.size();) {
    auto next = run + 1;
    auto end =
      uint64_t{_records[run].offset} + kRecordHeaderSize + _records[run].size;
    while (next < _records.size() && _records[next].offset == end) {
      end += kRecordHeaderSize + _records[next].size;
      ++next;
    }
    const auto bytes = end - _records[run].offset;
    _shp->Read(_buffer.data() + position, bytes, _records[run].offset);
    position += bytes;
    run = next;
  }
  _shapes.clear();
  position = 0;
  for (size_t i = 0; i < _records.size(); ++i) {
    _shapes.push_back(ParseShape(
      _buffer.data() + position + kRecordHeaderSize, _records[i].size,
      first + static_cast<uint32_t>(i) + 1, _type, _path));
    position += kRecordHeaderSize + _records[i].size;
  }
  return _shapes;
}

DbfReader::DbfReader(duckdb::FileSystem& fs, std::string_view path) {
  _file = OpenSibling(fs, path, ".dbf", ".DBF", _path);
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

uint32_t DbfReader::Read(uint32_t first, uint32_t count) {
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
  _buffer.resize(bytes);
  _file->Read(_buffer.data(), bytes, begin);
  return count;
}

}  // namespace irs::shapefile
