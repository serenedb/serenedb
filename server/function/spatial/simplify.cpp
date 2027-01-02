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

#include "iresearch/utils/geo/simplify.hpp"

#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/geo/shape_filter.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::EmptyMembers;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Path;
using irs::geo::RowWriter;
using irs::geo::ShapeFilter;
using irs::geo::ShapeWriter;
using irs::geo::TopologySimplifier;
using irs::geo::Vertices;
using enum GeometryType;

class DistanceSimplifier {
 public:
  DistanceSimplifier(std::span<const Vector> args, Vector& result)
    : _writer{args, result} {}

  std::optional<string_t> Simplify(const GeometryRow& row, double tolerance,
                                   bool keeps_collapsed) {
    _filter.Read(row, EmptyMembers::Keep,
                 [&](GeometryType type, uint32_t part, const Vertices& vertices,
                     Columns& kept) {
                   const bool is_shell = type == POLYGON && part == 0;
                   const uint32_t least = keeps_collapsed && is_shell ? 4 : 2;
                   Filter(type, vertices, tolerance, least, keeps_collapsed,
                          kept);
                 });
    if (_filter.IsEmpty() && !_filter.WasEmpty()) {
      return std::nullopt;
    }
    if (_filter.WasEmpty()) {
      return _writer.Same(row);
    }
    _filter.Write(_writer);
    return _writer.Finish();
  }

 private:
  void Filter(GeometryType type, const Vertices& vertices, double tolerance,
              uint32_t least, bool keeps_collapsed, Columns& kept) {
    const auto count = static_cast<uint32_t>(vertices.size());
    if (IsPointLike(type) || count < 3) {
      kept.Add(vertices);
      return;
    }
    _line.Clear();
    _line.Add(vertices);
    const auto far =
      _far.Keep(_line.Axis(0), _line.Axis(1), count, tolerance, least);
    const auto first = kept.size();
    for (uint32_t at = 0; at != count; ++at) {
      if (far[at] != 0) {
        kept.Add(vertices, at);
      }
    }
    const auto size = kept.size() - first;
    const bool is_point =
      size == 2 &&
      Columns::At(vertices, 0)[0] == Columns::At(vertices, count - 1)[0] &&
      Columns::At(vertices, 0)[1] == Columns::At(vertices, count - 1)[1];
    if (is_point && !keeps_collapsed) {
      kept.Resize(first);
    }
  }

  RowWriter _writer;
  ShapeFilter _filter;
  Columns _line;
  irs::geo::FarVertices _far;
};

void Simplify(DataChunk& args, ExpressionState&, Vector& result) {
  DistanceSimplifier simplifier{ArgumentsOf(args), result};
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double tolerance, bool keeps_collapsed) {
      return simplifier.Simplify(row, tolerance, keeps_collapsed);
    });
}

class PathReader {
 public:
  void Clear() {
    vertices.Clear();
    paths.clear();
  }

  void Begin(GeometryShape shape, uint32_t) noexcept { _type = shape.type; }
  void End() noexcept {}

  void Part(const Vertices& part) {
    if (part.size() < 2 || IsPointLike(_type)) {
      return;
    }
    const auto first = static_cast<uint32_t>(vertices.size());
    vertices.Add(part);
    paths.push_back({.first = first,
                     .size = static_cast<uint32_t>(part.size()),
                     .is_ring = _type == POLYGON});
  }

  Columns vertices;
  std::vector<Path> paths;

 private:
  GeometryType _type = POINT;
};

class PathWriter {
 public:
  PathWriter(ShapeWriter& writer, const PathReader& reader,
             std::span<const uint8_t> kept)
    : _writer{writer}, _reader{reader}, _kept{kept} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _type = shape.type;
    _writer.Begin(shape, parts);
  }
  void End() { _writer.End(); }

  void Part(const Vertices& part) {
    if (part.size() < 2 || IsPointLike(_type)) {
      _writer.Part(part);
      return;
    }
    const auto& path = _reader.paths[_next++];
    _line.Clear();
    auto end = path.size;
    while (_kept[path.first + end - 1] == 0) {
      --end;
    }
    if (_kept[path.first] == 0) {
      _line.Add(part, end - 1);
    }
    for (uint32_t at = 0; at != end; ++at) {
      if (_kept[path.first + at] != 0) {
        _line.Add(part, at);
      }
    }
    _writer.Part(_line.View());
  }

 private:
  ShapeWriter& _writer;
  const PathReader& _reader;
  std::span<const uint8_t> _kept;
  Columns _line;
  GeometryType _type = POINT;
  size_t _next = 0;
};

void SimplifyWithTopology(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PathReader reader;
  TopologySimplifier simplifier;
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double tolerance) {
      if (!(tolerance >= 0)) {
        irs::geo::ThrowNegativeDistance();
      }
      reader.Clear();
      row.Read(reader);
      simplifier.Simplify(reader.vertices.Axis(0), reader.vertices.Axis(1),
                          reader.paths, tolerance);
      row.Read(PathWriter{writer, reader, simplifier.Kept()});
      return writer.Finish();
    });
}

}  // namespace

ScalarFunction StSimplifyFun::GetFunction() {
  return MakeGeoFunction(
    kAllAxes, {Geom(), Number("tolerance"), Flag("preservecollapsed", false)},
    LogicalType::GEOMETRY(), Simplify);
}

ScalarFunction StSimplifypreservetopologyFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom(), Number("tolerance")},
                         LogicalType::GEOMETRY(), SimplifyWithTopology);
}

}  // namespace duckdb
