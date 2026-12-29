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

#include "server/formats/flatgeobuf/layout.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
#include "server/formats/arrow/flatbuffer.hpp"

namespace irs::flatgeobuf {

using duckdb::CoordinateReferenceSystem;
using duckdb::FlatBufferBuilder;
using duckdb::FlatBufferTable;
using duckdb::LogicalType;

Header ReadHeader(std::span<const std::byte> bytes) {
  const auto root = FlatBufferTable::Root(
    reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
  const auto at = [](auto field) { return std::to_underlying(field); };
  Header header{
    .name = std::string{root.String(at(HeaderField::Name))},
    .type =
      static_cast<ShapeType>(root.Scalar<uint8_t>(at(HeaderField::Type), 0)),
    .has_z = root.Scalar<uint8_t>(at(HeaderField::HasZ), 0) != 0,
    .has_m = root.Scalar<uint8_t>(at(HeaderField::HasM), 0) != 0,
    .node_size = root.Scalar<uint16_t>(at(HeaderField::NodeSize), kNodeSize),
    .count = root.Scalar<uint64_t>(at(HeaderField::Count), 0),
  };
  const auto envelope = root.Vector(at(HeaderField::Envelope), sizeof(double));
  if (Bounds bounds; envelope.Size() >= bounds.size()) {
    const auto axes = envelope.Size() / 2;
    bounds = {envelope.Scalar<double>(0), envelope.Scalar<double>(1),
              envelope.Scalar<double>(axes), envelope.Scalar<double>(axes + 1)};
    header.bounds = bounds;
  }
  const auto columns = root.Vector(at(HeaderField::Columns), sizeof(uint32_t));
  for (duckdb::idx_t index = 0; index != columns.Size(); ++index) {
    const auto column = columns.Table(index);
    header.columns.push_back(
      {.name = std::string{column.String(at(ColumnField::Name))},
       .type = static_cast<ColumnType>(
         column.Scalar<uint8_t>(at(ColumnField::Type), 0)),
       .precision = column.Scalar<int32_t>(at(ColumnField::Precision), -1),
       .scale = column.Scalar<int32_t>(at(ColumnField::Scale), -1)});
  }
  if (const auto crs = root.Table(at(HeaderField::Crs)); crs.Exists()) {
    const auto organization = crs.String(at(CrsField::Organization));
    const auto code = crs.Scalar<int32_t>(at(CrsField::Code), 0);
    header.wkt = crs.String(at(CrsField::Wkt));
    if (code > 0) {
      header.srid =
        CoordinateReferenceSystem{
          absl::StrCat(organization.empty() ? "EPSG" : organization, ":", code)}
          .GetSrid();
    }
    if (header.srid == 0) {
      const auto written = geo::ReadCoordinateSystem(header.wkt);
      const auto known = written ? written->Identify() : std::nullopt;
      header.srid = known ? known->Srid() : 0;
    }
  }
  return header;
}

std::string WriteHeader(const Header& header) {
  FlatBufferBuilder builder;
  const auto at = [](auto field) { return std::to_underlying(field); };
  std::vector<FlatBufferBuilder::Ref> columns;
  for (const auto& column : header.columns) {
    const auto name = builder.CreateString(column.name);
    builder.StartTable();
    builder.AddOffset(at(ColumnField::Name), name);
    if (column.precision >= 0) {
      builder.AddScalar(at(ColumnField::Precision), column.precision);
    }
    if (column.scale >= 0) {
      builder.AddScalar(at(ColumnField::Scale), column.scale);
    }
    builder.AddScalar(at(ColumnField::Type), std::to_underlying(column.type));
    columns.push_back(builder.EndTable());
  }
  const auto column_list = builder.CreateOffsetVector(columns);
  std::optional<FlatBufferBuilder::Ref> crs;
  if (header.srid != 0 || !header.wkt.empty()) {
    const auto name = CoordinateReferenceSystem::NameOf(
      header.srid, CoordinateReferenceSystem::NameForm::Short);
    const auto organization =
      builder.CreateString(std::string_view{name}.substr(0, name.find(':')));
    std::optional<FlatBufferBuilder::Ref> wkt;
    if (!header.wkt.empty()) {
      wkt = builder.CreateString(header.wkt);
    }
    builder.StartTable();
    if (header.srid != 0) {
      builder.AddOffset(at(CrsField::Organization), organization);
      builder.AddScalar(at(CrsField::Code), static_cast<int32_t>(header.srid));
    }
    if (wkt) {
      builder.AddOffset(at(CrsField::Wkt), *wkt);
    }
    crs = builder.EndTable();
  }
  std::optional<FlatBufferBuilder::Ref> envelope;
  if (header.bounds) {
    envelope =
      builder.CreateVector(header.bounds->data(), header.bounds->size(),
                           sizeof(double), alignof(double));
  }
  const auto name = builder.CreateString(header.name);
  builder.StartTable();
  builder.AddScalar(at(HeaderField::Count), header.count);
  builder.AddOffset(at(HeaderField::Name), name);
  if (envelope) {
    builder.AddOffset(at(HeaderField::Envelope), *envelope);
  }
  if (!columns.empty()) {
    builder.AddOffset(at(HeaderField::Columns), column_list);
  }
  if (crs) {
    builder.AddOffset(at(HeaderField::Crs), *crs);
  }
  builder.AddScalar(at(HeaderField::NodeSize), header.node_size);
  builder.AddScalar(at(HeaderField::Type), std::to_underlying(header.type));
  builder.AddScalar(at(HeaderField::HasZ), uint8_t{header.has_z});
  builder.AddScalar(at(HeaderField::HasM), uint8_t{header.has_m});
  return std::string{builder.FinishSizePrefixed(builder.EndTable())};
}

LogicalType TypeOf(const Column& column) {
  switch (column.type) {
    case ColumnType::Byte:
      return LogicalType::TINYINT;
    case ColumnType::UByte:
      return LogicalType::UTINYINT;
    case ColumnType::Bool:
      return LogicalType::BOOLEAN;
    case ColumnType::Short:
      return LogicalType::SMALLINT;
    case ColumnType::UShort:
      return LogicalType::USMALLINT;
    case ColumnType::Int:
      return LogicalType::INTEGER;
    case ColumnType::UInt:
      return LogicalType::UINTEGER;
    case ColumnType::Long:
      return LogicalType::BIGINT;
    case ColumnType::ULong:
      return LogicalType::UBIGINT;
    case ColumnType::Float:
      return LogicalType::FLOAT;
    case ColumnType::Double:
      return LogicalType::DOUBLE;
    case ColumnType::String:
      return LogicalType::VARCHAR;
    case ColumnType::Json:
      return LogicalType::JSON();
    case ColumnType::DateTime:
      return LogicalType::TIMESTAMP;
    case ColumnType::Binary:
      return LogicalType::BLOB;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("invalid FlatGeobuf: the column \"", column.name,
            "\" has the unknown type ", std::to_underlying(column.type)));
}

LogicalType GeometryOf(const Header& header) {
  if (header.srid != 0) {
    return LogicalType::GEOMETRY(CoordinateReferenceSystem::NameOf(
      header.srid, CoordinateReferenceSystem::NameForm::Short));
  }
  if (!header.wkt.empty()) {
    const CoordinateReferenceSystem crs{header.wkt};
    if (crs.IsComplete()) {
      return LogicalType::GEOMETRY(header.wkt);
    }
  }
  return LogicalType::GEOMETRY();
}

TreeLayout::TreeLayout(uint64_t count, uint16_t node_size)
  : _node_size{std::max<uint16_t>(node_size, 2)} {
  if (count == 0) {
    return;
  }
  uint64_t total = 0;
  auto size = count;
  while (true) {
    _levels.push_back({.first = 0, .count = size});
    total += size;
    if (size == 1 && _levels.size() > 1) {
      break;
    }
    size = size / _node_size + (size % _node_size != 0);
  }
  for (auto& level : _levels) {
    total -= level.count;
    level.first = total;
  }
}

Node ReadNode(const std::byte* bytes) noexcept {
  const auto number = [&](size_t index) {
    return absl::little_endian::Load<double>(bytes + index * sizeof(double));
  };
  return {.offset = absl::little_endian::Load64(bytes + 4 * sizeof(double)),
          .low = {number(0), number(1)},
          .high = {number(2), number(3)}};
}

namespace {

void WriteNode(const Node& node, char* out) noexcept {
  for (const auto& corner : {node.low, node.high}) {
    for (const auto value : corner) {
      absl::little_endian::Store(out, value);
      out += sizeof(double);
    }
  }
  absl::little_endian::Store64(out, node.offset);
}

}  // namespace

void WriteTree(const TreeLayout& layout, std::span<const Node> leaves,
               absl::FunctionRef<void(std::string_view)> write) {
  constexpr size_t kNodesAtOnce = 1 << 14;
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  const auto levels = layout.LevelsFromLeaves();
  std::vector<std::vector<Node>> above(levels.size() - 1);
  auto below = leaves;
  for (size_t level = 0; level != above.size(); ++level) {
    auto& nodes = above[level];
    nodes.reserve(levels[level + 1].count);
    for (size_t first = 0; first < below.size(); first += layout.NodeSize()) {
      Node node{.offset = levels[level].first + first,
                .low = {kInfinity, kInfinity},
                .high = {-kInfinity, -kInfinity}};
      const auto last = std::min(first + layout.NodeSize(), below.size());
      for (auto child = first; child != last; ++child) {
        for (size_t axis = 0; axis != 2; ++axis) {
          node.low[axis] = std::min(node.low[axis], below[child].low[axis]);
          node.high[axis] = std::max(node.high[axis], below[child].high[axis]);
        }
      }
      nodes.push_back(node);
    }
    below = nodes;
  }
  std::string bytes;
  for (auto level = levels.size(); level-- > 0;) {
    auto rest = level == 0 ? leaves : std::span<const Node>{above[level - 1]};
    while (!rest.empty()) {
      const auto count = std::min(rest.size(), kNodesAtOnce);
      bytes.resize(count * TreeLayout::kNodeBytes);
      for (size_t at = 0; at != count; ++at) {
        WriteNode(rest[at], bytes.data() + at * TreeLayout::kNodeBytes);
      }
      write(bytes);
      rest = rest.subspan(count);
    }
  }
}

}  // namespace irs::flatgeobuf
