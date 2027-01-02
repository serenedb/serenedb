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

#include "iresearch/utils/geo/normalize.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <compare>
#include <cstdint>
#include <span>

#include "iresearch/utils/geo/orientation.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace irs::geo {
namespace {

using duckdb::GeometryType;
using duckdb::idx_t;
using duckdb::string_t;
using duckdb::WKBReader;

std::strong_ordering Compare(const Point& left, const Point& right) noexcept {
  const auto x = std::strong_order(left.x, right.x);
  return x != 0 ? x : std::strong_order(left.y, right.y);
}

Point At(const Vertices& vertices, idx_t at) noexcept {
  return {vertices.X(at) + 0.0, vertices.Y(at) + 0.0};
}

void Reverse(Columns& columns) {
  for (size_t axis = 0; axis != kAxes; ++axis) {
    auto* values = columns.Axis(axis);
    std::reverse(values, values + columns.size());
  }
}

bool IsClosed(const Vertices& line) noexcept {
  const auto count = line.size();
  return count > 2 && At(line, 0) == At(line, count - 1);
}

void TurnRing(const Vertices& ring, bool clockwise, Columns& out) {
  const auto count = ring.size() - 1;
  idx_t first = 0;
  for (idx_t at = 1; at != count; ++at) {
    if (Compare(At(ring, at), At(ring, first)) < 0) {
      first = at;
    }
  }
  const bool is_reversed =
    IsCounterClockwise(static_cast<uint32_t>(ring.size()), [&](uint32_t at) {
      const auto vertex = first + at;
      return At(ring, vertex < count ? vertex : vertex - count);
    }) == clockwise;
  out.Resize(ring.size());
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (!ring.Has(axis)) {
      continue;
    }
    auto* to = out.Axis(axis);
    const auto copy = [&](idx_t from, idx_t end) {
      for (; from != end; ++from) {
        *to++ = ring.At(axis, from);
      }
    };
    const auto copy_back = [&](idx_t from, idx_t end) {
      while (from != end) {
        *to++ = ring.At(axis, --from);
      }
    };
    if (is_reversed) {
      copy_back(first + 1, 0);
      copy_back(count, first);
    } else {
      copy(first, count);
      copy(0, first + 1);
    }
  }
}

std::strong_ordering CompareVertices(const Vertices& left,
                                     const Vertices& right) noexcept {
  if (left.size() != right.size()) {
    return left.size() <=> right.size();
  }
  for (idx_t at = 0; at != left.size(); ++at) {
    if (const auto order = Compare(At(left, at), At(right, at)); order != 0) {
      return order;
    }
  }
  return std::strong_ordering::equal;
}

int RankOf(GeometryType type) noexcept {
  using enum GeometryType;
  switch (type) {
    case POINT:
      return 0;
    case MULTIPOINT:
      return 1;
    case LINESTRING:
      return 2;
    case MULTILINESTRING:
      return 3;
    case POLYGON:
      return 4;
    case MULTIPOLYGON:
      return 5;
    default:
      return 6;
  }
}

class PartComparison {
 public:
  PartComparison(const string_t& left, const string_t& right) noexcept
    : _left{left.GetData(), static_cast<uint32_t>(left.GetSize())},
      _right{right.GetData(), static_cast<uint32_t>(right.GetSize())} {}

  std::strong_ordering Compare() {
    using enum GeometryType;
    duckdb::StackDepth::Check();
    const auto [left, vertex] = _left.ReadHeader();
    const auto [right, _] = _right.ReadHeader();
    _width = duckdb::GetDimensions(vertex) * sizeof(double);
    if (left != right) {
      return RankOf(left) <=> RankOf(right);
    }
    if (left == POINT) {
      const auto own = Take(_left, 1);
      const auto other = Take(_right, 1);
      if (own.IsEmpty(0) || other.IsEmpty(0)) {
        return !own.IsEmpty(0) <=> !other.IsEmpty(0);
      }
      return CompareVertices(own, other);
    }
    if (left == LINESTRING) {
      return CompareLines();
    }
    const auto own = _left.Read<uint32_t>();
    const auto other = _right.Read<uint32_t>();
    for (uint32_t part = 0; part != std::min(own, other); ++part) {
      const auto order = left == POLYGON ? CompareLines() : Compare();
      if (order != 0) {
        return order;
      }
      if (left == POLYGON && part == 0 && own != other) {
        break;
      }
    }
    return own <=> other;
  }

 private:
  Vertices Take(WKBReader& reader, uint32_t count) const {
    const auto* data =
      duckdb::const_data_ptr_cast(reader.Reserve(count * _width));
    return {{data, data + sizeof(double), nullptr, nullptr},
            static_cast<uint32_t>(_width),
            count};
  }

  std::strong_ordering CompareLines() {
    const auto left = _left.Read<uint32_t>();
    const auto right = _right.Read<uint32_t>();
    return CompareVertices(Take(_left, left), Take(_right, right));
  }

  WKBReader _left;
  WKBReader _right;
  size_t _width = 0;
};

}  // namespace

string_t Normalizer::Normalize(const GeometryRow& row, ShapeWriter& writer) {
  _tree.Read(row);
  _heap.Destroy();
  Write(_tree.Root(), writer);
  return writer.Finish();
}

string_t Normalizer::PartOf(const Member& member) {
  if (!member.node) {
    if (member.shape.type == GeometryType::LINESTRING) {
      WriteLine(member.vertices, _part_writer);
    } else {
      geo::Write(_tree, member, _part_writer);
    }
    return _part_writer.Finish();
  }
  ShapeWriter writer{_heap};
  Write(*member.node, writer);
  return writer.Finish();
}

void Normalizer::Write(const GeometryTree::Node& node, ShapeWriter& writer) {
  using enum GeometryType;
  duckdb::StackDepth::Check();
  switch (node.Type()) {
    case POINT:
      _tree.Write(node, writer);
      return;
    case LINESTRING:
      WriteLine(_tree.RunsOf(node)[0], writer);
      return;
    case POLYGON:
      WritePolygon(node, writer);
      return;
    default:
      break;
  }
  std::vector<string_t> parts;
  parts.reserve(node.parts);
  _tree.ForEachMember(
    node, [&](const Member& member) { parts.push_back(PartOf(member)); });
  ordering::UnstableSort(std::span{parts},
                         [](const string_t& left, const string_t& right) {
                           return PartComparison{left, right}.Compare() > 0;
                         });
  writer.Begin(node.shape, static_cast<uint32_t>(parts.size()));
  for (const auto& part : parts) {
    writer.Append(part);
  }
  writer.End();
}

void Normalizer::WriteLine(const Vertices& line, ShapeWriter& writer) {
  if (_rings.empty()) {
    _rings.emplace_back();
  }
  auto& out = _rings.front();
  if (IsClosed(line)) {
    TurnRing(line, /*clockwise=*/true, out);
  } else {
    out.Clear();
    out.Add(line);
    const auto count = line.size();
    for (idx_t at = 0; at < count / 2; ++at) {
      const auto order = Compare(At(line, at), At(line, count - 1 - at));
      if (order != 0) {
        if (order > 0) {
          Reverse(out);
        }
        break;
      }
    }
  }
  writer.Begin({GeometryType::LINESTRING, _tree.Root().shape.vertex}, 1);
  writer.Part(out.View());
  writer.End();
}

void Normalizer::WritePolygon(const GeometryTree::Node& node,
                              ShapeWriter& writer) {
  const auto runs = _tree.RunsOf(node);
  if (_rings.size() < runs.size()) {
    _rings.resize(runs.size());
  }
  std::vector<Vertices> rings;
  rings.reserve(runs.size());
  for (size_t at = 0; at != runs.size(); ++at) {
    if (runs[at].size() > 1) {
      TurnRing(runs[at], /*clockwise=*/at == 0, _rings[at]);
    } else {
      _rings[at].Clear();
      _rings[at].Add(runs[at]);
    }
    rings.push_back(_rings[at].View());
  }
  if (!rings.empty()) {
    ordering::UnstableSort(std::span{rings}.subspan(1),
                           [](const Vertices& left, const Vertices& right) {
                             return CompareVertices(left, right) > 0;
                           });
  }
  writer.Begin(node.shape, static_cast<uint32_t>(rings.size()));
  for (const auto& ring : rings) {
    writer.Part(ring);
  }
  writer.End();
}

}  // namespace irs::geo
