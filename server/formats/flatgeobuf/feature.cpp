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

#include "server/formats/flatgeobuf/feature.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/text/timestamp.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::flatgeobuf {
namespace {

using duckdb::FlatBufferTable;
using duckdb::FlatVector;
using duckdb::GeometryType;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::LogicalTypeId;
using duckdb::string_t;
using duckdb::Vector;
using duckdb::VertexType;
using enum duckdb::GeometryType;

using Bytes = ScratchVector<std::byte>;

template<typename... Parts>
[[noreturn]] IRS_NO_INLINE void ThrowInvalid(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                  ERR_MSG("invalid FlatGeobuf: ", parts...));
}

template<typename Field>
constexpr idx_t Id(Field field) noexcept {
  return std::to_underlying(field);
}

FlatBufferTable FeatureOf(std::span<const std::byte> bytes) {
  return FlatBufferTable::Root(reinterpret_cast<const uint8_t*>(bytes.data()),
                               bytes.size());
}

VertexType AxesOf(const Header& header) noexcept {
  return header.has_z ? (header.has_m ? VertexType::XYZM : VertexType::XYZ)
                      : (header.has_m ? VertexType::XYM : VertexType::XY);
}

}  // namespace

ShapeDecoder::ShapeDecoder(const Header& header, duckdb::StringHeap& heap)
  : _writer{heap}, _type{header.type}, _axes{AxesOf(header)} {}

bool ShapeDecoder::Decode(std::span<const std::byte> feature, string_t& out) {
  const auto geometry = FeatureOf(feature).Table(Id(FeatureField::Geometry));
  if (!geometry.Exists()) {
    return false;
  }
  _writer.Clear();
  _unread = feature.size();
  Shape(geometry, _type);
  out = _writer.Finish();
  return true;
}

void ShapeDecoder::CheckTable() {
  duckdb::StackDepth::Check();
  Spend(sizeof(uint32_t));
}

void ShapeDecoder::Spend(size_t bytes) {
  if (bytes > _unread) {
    ThrowInvalid("parts of a shape lie on top of each other");
  }
  _unread -= bytes;
}

duckdb::FlatBufferVector ShapeDecoder::VectorOf(const FlatBufferTable& table,
                                                GeometryField field,
                                                size_t width) {
  const auto vector = table.Vector(Id(field), width);
  Spend(vector.Size() * width);
  return vector;
}

geo::Vertices ShapeDecoder::VerticesOf(const FlatBufferTable& table) {
  constexpr uint32_t kWidth = sizeof(double);
  const auto places = VectorOf(table, GeometryField::Xy, kWidth);
  if (places.Size() % 2 != 0) {
    ThrowInvalid("a shape has an x without a y");
  }
  const auto count = places.Size() / 2;
  if (count == 0) {
    return {{}, kWidth, 0};
  }
  const auto* first = places.Element(0);
  const geo::Vertices flat{
    {first, first + kWidth, nullptr, nullptr}, 2 * kWidth, count};
  if (_axes == VertexType::XY) {
    return flat;
  }
  _columns.Clear();
  _columns.Add(flat);
  for (const auto& [axis, field] :
       {std::pair{2, GeometryField::Z}, std::pair{3, GeometryField::M}}) {
    if (!geo::HasAxis(_axes, axis)) {
      continue;
    }
    const auto values = VectorOf(table, field, kWidth);
    auto* out = _columns.Axis(axis);
    if (values.Size() == 0) {
      std::fill_n(out, count, std::numeric_limits<double>::quiet_NaN());
    } else if (values.Size() == count) {
      std::memcpy(out, values.Element(0), count * kWidth);
    } else {
      ThrowInvalid("a shape has ", count, " places and ", values.Size(),
                   " heights or measures");
    }
  }
  return _columns.View();
}

void ShapeDecoder::Lines(const FlatBufferTable& table, GeometryType type) {
  const auto vertices = VerticesOf(table);
  const auto ends = VectorOf(table, GeometryField::Ends, sizeof(uint32_t));
  if (ends.Size() == 0) {
    _writer.Begin({type, _axes}, vertices.size() != 0);
    if (vertices.size() != 0) {
      _writer.Part(vertices);
    }
    _writer.End();
    return;
  }
  _writer.Begin({type, _axes}, static_cast<uint32_t>(ends.Size()));
  uint32_t first = 0;
  for (idx_t part = 0; part != ends.Size(); ++part) {
    const auto end = ends.Scalar<uint32_t>(part);
    if (end < first || end > vertices.size()) {
      ThrowInvalid("a part ends at ", end, " of ", vertices.size(), " places");
    }
    _writer.Part(Slice(vertices, first, end - first));
    first = end;
  }
  _writer.End();
}

void ShapeDecoder::Shape(const FlatBufferTable& table, ShapeType type) {
  CheckTable();
  if (type == ShapeType::Unknown) {
    type =
      static_cast<ShapeType>(table.Scalar<uint8_t>(Id(GeometryField::Type), 0));
  }
  if (type == ShapeType::Unknown || type > ShapeType::GeometryCollection) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("FlatGeobuf's geometry type ",
                            std::to_underlying(type), " is not supported"));
  }
  const duckdb::GeometryShape shape{
    static_cast<GeometryType>(std::to_underlying(type)), _axes};
  if (shape.type == POLYGON || shape.type == MULTILINESTRING) {
    Lines(table, shape.type);
    return;
  }
  if (shape.type <= MULTIPOINT) {
    const auto vertices = VerticesOf(table);
    const auto count = static_cast<uint32_t>(vertices.size());
    if (count == 0) {
      _writer.Empty(shape);
      return;
    }
    _writer.Begin(shape, count);
    _writer.Part(vertices);
    _writer.End();
    return;
  }
  const auto parts = VectorOf(table, GeometryField::Parts, sizeof(uint32_t));
  if (shape.type == MULTIPOLYGON && parts.Size() == 0 &&
      table.Has(Id(GeometryField::Xy))) {
    _writer.Begin(shape, 1);
    Lines(table, POLYGON);
    _writer.End();
    return;
  }
  _writer.Begin(shape, static_cast<uint32_t>(parts.Size()));
  for (idx_t part = 0; part != parts.Size(); ++part) {
    if (shape.type == MULTIPOLYGON) {
      CheckTable();
      Lines(parts.Table(part), POLYGON);
    } else {
      Shape(parts.Table(part), ShapeType::Unknown);
    }
  }
  _writer.End();
}

namespace {

bool IsText(ColumnType type) noexcept {
  return type == ColumnType::String || type == ColumnType::Json ||
         type == ColumnType::DateTime || type == ColumnType::Binary;
}

size_t WidthOf(ColumnType type) noexcept {
  switch (type) {
    case ColumnType::Byte:
    case ColumnType::UByte:
    case ColumnType::Bool:
      return 1;
    case ColumnType::Short:
    case ColumnType::UShort:
      return 2;
    case ColumnType::Long:
    case ColumnType::ULong:
    case ColumnType::Double:
      return 8;
    default:
      return 4;
  }
}

std::string_view TextAt(const std::byte* place) noexcept {
  return {reinterpret_cast<const char*>(place) + sizeof(uint32_t),
          absl::little_endian::Load32(place)};
}

duckdb::timestamp_t InstantOf(std::string_view text) {
  duckdb::timestamp_t instant;
  bool has_offset = false;
  string_t zone{nullptr, 0};
  if (duckdb::Timestamp::TryConvertTimestampTZ(
        text.data(), text.size(), instant, /*use_offset=*/true, has_offset,
        zone) != duckdb::TimestampCastResult::SUCCESS ||
      zone.GetSize() != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("invalid input syntax for type timestamp: \"", text, "\""));
  }
  return instant;
}

}  // namespace

PropertyReader::PropertyReader(const Header& header,
                               std::span<const uint32_t> wanted)
  : _header{header}, _slots(header.columns.size(), kUnwanted) {
  for (const auto column : wanted) {
    if (_slots[column] == kUnwanted) {
      _slots[column] = _wanted++;
    }
  }
}

void PropertyReader::Load(const FeatureBlock& block, size_t first,
                          size_t count) {
  if (_wanted == 0) {
    return;
  }
  _places.assign(count * _wanted, nullptr);
  for (size_t at = 0; at != count; ++at) {
    Locate(block[first + at], _places.data() + at * _wanted);
  }
}

void PropertyReader::Locate(std::span<const std::byte> feature,
                            const std::byte** places) {
  const auto properties =
    FeatureOf(feature).Vector(Id(FeatureField::Properties), 1);
  if (properties.Size() == 0) {
    return;
  }
  const auto* at =
    reinterpret_cast<const std::byte*>(properties.data + properties.position);
  const auto* const end = at + properties.Size();
  const auto require = [&](size_t size) {
    if (static_cast<size_t>(end - at) < size) {
      ThrowInvalid("a property is cut off");
    }
  };
  while (end - at >= static_cast<ptrdiff_t>(sizeof(uint16_t))) {
    const auto column = absl::little_endian::Load16(at);
    at += sizeof(uint16_t);
    if (column >= _slots.size()) {
      ThrowInvalid("a feature has a value for column ", column, " of ",
                   _slots.size());
    }
    const auto type = _header.columns[column].type;
    size_t size = WidthOf(type);
    require(size);
    if (IsText(type)) {
      size += absl::little_endian::Load32(at);
      require(size);
    }
    if (const auto slot = _slots[column]; slot != kUnwanted) {
      places[slot] = at;
    }
    at += size;
  }
}

void PropertyReader::Decode(Vector& out, uint32_t column,
                            std::span<const uint32_t> rows,
                            idx_t offset) const {
  const auto slot = _slots[column];
  const auto fill = [&]<typename T>(auto&& load) {
    auto* values = FlatVector::GetDataMutable<T>(out);
    for (size_t at = 0; at != rows.size(); ++at) {
      if (const auto* place = _places[rows[at] * _wanted + slot]) {
        values[offset + at] = load(place);
      } else {
        FlatVector::SetNull(out, offset + at, true);
      }
    }
  };
  const auto number = [&]<typename T> {
    fill.template operator()<T>([](const std::byte* place) {
      return absl::little_endian::Load<T>(place);
    });
  };
  const auto& [name, type] = _header.columns[column];
  switch (type) {
    case ColumnType::Byte:
      number.template operator()<int8_t>();
      break;
    case ColumnType::UByte:
      number.template operator()<uint8_t>();
      break;
    case ColumnType::Bool:
      fill.template operator()<bool>(
        [](const std::byte* place) { return *place != std::byte{0}; });
      break;
    case ColumnType::Short:
      number.template operator()<int16_t>();
      break;
    case ColumnType::UShort:
      number.template operator()<uint16_t>();
      break;
    case ColumnType::Int:
      number.template operator()<int32_t>();
      break;
    case ColumnType::UInt:
      number.template operator()<uint32_t>();
      break;
    case ColumnType::Long:
      number.template operator()<int64_t>();
      break;
    case ColumnType::ULong:
      number.template operator()<uint64_t>();
      break;
    case ColumnType::Float:
      number.template operator()<float>();
      break;
    case ColumnType::Double:
      number.template operator()<double>();
      break;
    case ColumnType::DateTime:
      fill.template operator()<duckdb::timestamp_t>(
        [](const std::byte* place) { return InstantOf(TextAt(place)); });
      break;
    case ColumnType::Binary:
      fill.template operator()<string_t>([&](const std::byte* place) {
        const auto bytes = TextAt(place);
        return duckdb::StringVector::AddStringOrBlob(out, bytes.data(),
                                                     bytes.size());
      });
      break;
    case ColumnType::String:
    case ColumnType::Json:
      fill.template operator()<string_t>([&](const std::byte* place) {
        const auto text = TextAt(place);
        if (!utf8_utils::IsValid(text.data(), text.size())) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
            ERR_MSG("invalid byte sequence for encoding \"UTF8\" in column \"",
                    name, "\""));
        }
        return duckdb::StringVector::AddString(out, text);
      });
      break;
  }
}

std::optional<ColumnType> ColumnTypeOf(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return ColumnType::Bool;
    case LogicalTypeId::TINYINT:
      return ColumnType::Byte;
    case LogicalTypeId::UTINYINT:
      return ColumnType::UByte;
    case LogicalTypeId::SMALLINT:
      return ColumnType::Short;
    case LogicalTypeId::USMALLINT:
      return ColumnType::UShort;
    case LogicalTypeId::INTEGER:
      return ColumnType::Int;
    case LogicalTypeId::UINTEGER:
      return ColumnType::UInt;
    case LogicalTypeId::BIGINT:
      return ColumnType::Long;
    case LogicalTypeId::UBIGINT:
      return ColumnType::ULong;
    case LogicalTypeId::FLOAT:
      return ColumnType::Float;
    case LogicalTypeId::DOUBLE:
      return ColumnType::Double;
    case LogicalTypeId::VARCHAR:
      return type.IsJSONType() ? ColumnType::Json : ColumnType::String;
    case LogicalTypeId::BLOB:
      return ColumnType::Binary;
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return ColumnType::DateTime;
    default:
      return std::nullopt;
  }
}

LogicalType WrittenAs(const LogicalType& type) {
  if (ColumnTypeOf(type)) {
    return type;
  }
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      return LogicalType::DOUBLE;
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
      return LogicalType::TIMESTAMP;
    default:
      return LogicalType::VARCHAR;
  }
}

Node Summary::Nowhere() noexcept {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  return {.low = {kInfinity, kInfinity}, .high = {-kInfinity, -kInfinity}};
}

namespace {

void Extend(Node& box, const Node& other) noexcept {
  for (size_t axis = 0; axis != 2; ++axis) {
    box.low[axis] = std::min(box.low[axis], other.low[axis]);
    box.high[axis] = std::max(box.high[axis], other.high[axis]);
  }
}

}  // namespace

void Summary::Add(const Summary& other) noexcept {
  count += other.count;
  types |= other.types;
  axes |= other.axes;
  Extend(box, other.box);
}

ShapeType Summary::Type() const noexcept {
  return std::has_single_bit(types)
           ? static_cast<ShapeType>(std::countr_zero(types))
           : ShapeType::Unknown;
}

namespace {

constexpr size_t kOffsetBytes = sizeof(uint32_t);

std::byte* Extend(Bytes& out, size_t size) {
  const auto had = out.size();
  out.resize(had + size);
  return out.data() + had;
}

void Point(Bytes& out, size_t field, size_t target) noexcept {
  absl::little_endian::Store32(out.data() + field,
                               static_cast<uint32_t>(target - field));
}

size_t StartVector(Bytes& out, size_t start, size_t count, size_t alignment) {
  const auto padding =
    (alignment - (out.size() - start + kOffsetBytes) % alignment) % alignment;
  std::memset(Extend(out, padding), 0, padding);
  const auto at = out.size();
  absl::little_endian::Store32(Extend(out, kOffsetBytes),
                               static_cast<uint32_t>(count));
  return at;
}

template<typename T>
void Append(Bytes& out, T value) {
  absl::little_endian::Store<T>(Extend(out, sizeof(T)), value);
}

void AppendText(Bytes& out, std::string_view text) {
  Append(out, static_cast<uint32_t>(text.size()));
  std::memcpy(Extend(out, text.size()), text.data(), text.size());
}

}  // namespace

size_t FeatureEncoder::Shape(const geo::GeometryTree::Node& node, Bytes& out,
                             size_t start) {
  constexpr size_t kVtable = 10 * sizeof(uint16_t);
  constexpr size_t kTable = 28;
  constexpr size_t kEnds = 4;
  constexpr size_t kPlaces = 8;
  constexpr size_t kHeights = 12;
  constexpr size_t kMeasures = 16;
  constexpr size_t kParts = 20;
  constexpr size_t kType = 24;
  const auto vtable = out.size();
  const auto table = vtable + kVtable;
  std::memset(Extend(out, kVtable + kTable), 0, kVtable + kTable);
  const auto entry = [&](size_t index, size_t value) {
    absl::little_endian::Store16(out.data() + vtable + index * sizeof(uint16_t),
                                 static_cast<uint16_t>(value));
  };
  const auto add = [&](GeometryField field, size_t place, size_t target) {
    entry(2 + Id(field), place);
    Point(out, table + place, target);
  };
  entry(0, kVtable);
  entry(1, kTable);
  entry(2 + Id(GeometryField::Type), kType);
  absl::little_endian::Store32(out.data() + table, kVtable);
  out[table + kType] = static_cast<std::byte>(node.Type());

  if (node.Type() == MULTIPOLYGON || node.Type() == GEOMETRYCOLLECTION) {
    if (node.parts == 0) {
      return table;
    }
    const auto parts = StartVector(out, start, node.parts, kOffsetBytes);
    add(GeometryField::Parts, kParts, parts);
    auto slot = out.size();
    Extend(out, node.parts * kOffsetBytes);
    _tree.ForEachChild(node, [&](const geo::GeometryTree::Node& child) {
      Point(out, slot, Shape(child, out, start));
      slot += kOffsetBytes;
    });
    return table;
  }

  const auto runs = _tree.RunsOf(node);
  const bool points = node.Type() == POINT || node.Type() == MULTIPOINT;
  const auto is_place = [&](const geo::Vertices& run, idx_t at) {
    return !points || !run.IsEmpty(at);
  };
  if (!points && node.Type() != LINESTRING &&
      (runs.size() > 1 || (runs.size() == 1 && runs[0].size() == 0))) {
    const auto ends = StartVector(out, start, runs.size(), kOffsetBytes);
    add(GeometryField::Ends, kEnds, ends);
    uint32_t end = 0;
    for (const auto& run : runs) {
      end += static_cast<uint32_t>(run.size());
      Append(out, end);
    }
  }
  size_t count = 0;
  for (const auto& run : runs) {
    for (idx_t at = 0; points && at != run.size(); ++at) {
      count += is_place(run, at);
    }
    count += points ? 0 : run.size();
  }
  if (count == 0) {
    return table;
  }
  add(GeometryField::Xy, kPlaces,
      StartVector(out, start, 2 * count, sizeof(double)));
  auto* to = Extend(out, 2 * count * sizeof(double));
  for (const auto& run : runs) {
    for (idx_t at = 0; at != run.size(); ++at) {
      if (!is_place(run, at)) {
        continue;
      }
      const std::array place{run.X(at), run.Y(at)};
      std::memcpy(to, place.data(), sizeof(place));
      to += sizeof(place);
      Extend(_box, {.low = place, .high = place});
      _sums[0] += place[0];
      _sums[1] += place[1];
    }
  }
  for (const auto& [axis, field, place] :
       {std::tuple{2, GeometryField::Z, kHeights},
        std::tuple{3, GeometryField::M, kMeasures}}) {
    if (!geo::HasAxis(node.shape.vertex, axis)) {
      continue;
    }
    add(field, place, StartVector(out, start, count, sizeof(double)));
    auto* values = Extend(out, count * sizeof(double));
    for (const auto& run : runs) {
      for (idx_t at = 0; at != run.size(); ++at) {
        if (is_place(run, at)) {
          absl::little_endian::Store(values, run.At(axis, at));
          values += sizeof(double);
        }
      }
    }
  }
  return table;
}

void FeatureEncoder::SetColumns(std::span<const Vector> vectors,
                                std::span<const uint16_t> fields) {
  _columns.clear();
  _columns.reserve(fields.size());
  for (uint16_t index = 0; index != fields.size(); ++index) {
    const auto& vector = vectors[fields[index]];
    auto& column = _columns.emplace_back();
    column.type = vector.GetType();
    column.index = index;
    vector.ToUnifiedFormat(column.format);
  }
}

void FeatureEncoder::Properties(idx_t row, Bytes& out) {
  for (const auto& [format, type, index] : _columns) {
    const auto at = format.sel->get_index(row);
    if (!format.validity.RowIsValid(at)) {
      continue;
    }
    const auto number = [&]<typename T> {
      Append(out, index);
      Append(out, duckdb::UnifiedVectorFormat::GetData<T>(format)[at]);
    };
    const auto text = [&](std::string_view value) {
      Append(out, index);
      AppendText(out, value);
    };
    switch (type.id()) {
      case LogicalTypeId::BOOLEAN:
        Append(out, index);
        Append(out,
               uint8_t{duckdb::UnifiedVectorFormat::GetData<bool>(format)[at]});
        break;
      case LogicalTypeId::TINYINT:
        number.template operator()<int8_t>();
        break;
      case LogicalTypeId::UTINYINT:
        number.template operator()<uint8_t>();
        break;
      case LogicalTypeId::SMALLINT:
        number.template operator()<int16_t>();
        break;
      case LogicalTypeId::USMALLINT:
        number.template operator()<uint16_t>();
        break;
      case LogicalTypeId::INTEGER:
        number.template operator()<int32_t>();
        break;
      case LogicalTypeId::UINTEGER:
        number.template operator()<uint32_t>();
        break;
      case LogicalTypeId::BIGINT:
        number.template operator()<int64_t>();
        break;
      case LogicalTypeId::UBIGINT:
        number.template operator()<uint64_t>();
        break;
      case LogicalTypeId::FLOAT:
        number.template operator()<float>();
        break;
      case LogicalTypeId::DOUBLE:
        number.template operator()<double>();
        break;
      case LogicalTypeId::DATE: {
        const auto date =
          duckdb::UnifiedVectorFormat::GetData<duckdb::date_t>(format)[at];
        if (date.IsFinite()) {
          char written[duckdb::kIsoTimestampMax];
          text({written, duckdb::WriteIsoDate(date, written)});
        }
        break;
      }
      case LogicalTypeId::TIMESTAMP:
      case LogicalTypeId::TIMESTAMP_TZ: {
        const auto instant =
          duckdb::UnifiedVectorFormat::GetData<duckdb::timestamp_t>(format)[at];
        if (instant.IsFinite()) {
          char written[duckdb::kIsoTimestampMax + 1];
          auto* end = duckdb::WriteIsoTimestamp(instant, written);
          if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
            *end++ = 'Z';
          }
          text({written, end});
        }
        break;
      }
      default:
        text(
          duckdb::UnifiedVectorFormat::GetData<string_t>(format)[at].AsView());
    }
  }
}

Node FeatureEncoder::Encode(const geo::GeometryRow* shape, idx_t row,
                            Bytes& out, Summary& summary) {
  constexpr size_t kRoot = 4;
  constexpr size_t kVtable = 8;
  constexpr size_t kTable = 16;
  constexpr size_t kGeometry = 4;
  constexpr size_t kProperties = 8;
  constexpr size_t kFixed = 28;
  constexpr size_t kAlignment = 8;
  const auto start = out.size();
  std::memset(Extend(out, kFixed), 0, kFixed);
  const auto entry = [&](size_t index, size_t value) {
    absl::little_endian::Store16(
      out.data() + start + kVtable + index * sizeof(uint16_t),
      static_cast<uint16_t>(value));
  };
  Point(out, start + kRoot, start + kTable);
  entry(0, kTable - kVtable);
  entry(1, kFixed - kTable);
  absl::little_endian::Store32(out.data() + start + kTable, kTable - kVtable);
  _box = Summary::Nowhere();
  _sums = {};
  ++summary.count;
  if (shape) {
    _tree.Read(*shape);
    const auto& root = _tree.Root();
    summary.types |= 1U << std::to_underlying(root.Type());
    summary.axes |= 1U << std::to_underlying(root.shape.vertex);
    entry(2 + Id(FeatureField::Geometry), kGeometry);
    Point(out, start + kTable + kGeometry, Shape(root, out, start));
    Extend(summary.box, _box);
    for (size_t axis = 0; axis != _sums.size(); ++axis) {
      if (std::isnan(_sums[axis])) {
        _box.low[axis] = -std::numeric_limits<double>::infinity();
        _box.high[axis] = std::numeric_limits<double>::infinity();
      }
    }
  }
  const auto properties = StartVector(out, start, 0, kOffsetBytes);
  const auto first = out.size();
  Properties(row, out);
  if (const auto size = out.size() - first; size != 0) {
    absl::little_endian::Store32(out.data() + properties,
                                 static_cast<uint32_t>(size));
    entry(2 + Id(FeatureField::Properties), kProperties);
    Point(out, start + kTable + kProperties, properties);
  } else {
    out.resize(properties);
  }
  const auto padding =
    (kAlignment - (out.size() - start) % kAlignment) % kAlignment;
  std::memset(Extend(out, padding), 0, padding);
  absl::little_endian::Store32(
    out.data() + start, static_cast<uint32_t>(out.size() - start - kRoot));
  return _box;
}

}  // namespace irs::flatgeobuf
