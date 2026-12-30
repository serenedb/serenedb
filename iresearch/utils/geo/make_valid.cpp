////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2021 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/make_valid.hpp"

#include <absl/algorithm/container.h>

#include <cmath>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/element_sink.hpp"

namespace irs::geo {
namespace {

bool IsFinite(const Point& point) noexcept {
  return std::isfinite(point.x) && std::isfinite(point.y);
}

void AddFinite(const PlaneShape& shape, const Run& run, LineSet& lines) {
  for (auto at = run.first; at != run.first + run.size; ++at) {
    if (const auto point = shape.At(at); IsFinite(point)) {
      lines.AddUnlessRepeated(point, shape.ZAt(at));
    }
  }
}

}  // namespace

void MakeValid::AddPoints() {
  for (uint32_t at = 0; at != _shape.VertexCount(); ++at) {
    if (const auto point = _shape.At(at); IsFinite(point)) {
      _result.Points().Add(point, _shape.ZAt(at));
    }
  }
}

void MakeValid::AddLines() {
  auto& lines = _result.Lines();
  for (const auto& run : _shape.Runs()) {
    AddFinite(_shape, run, lines);
    if (lines.OpenSize() == 1 &&
        (_method == RepairMethod::Linework || _keeps_collapsed)) {
      const auto at = lines.VertexCount() - 1;
      _result.Points().Add(lines.At(at), lines.ZAt(at));
    }
    if (lines.OpenSize() > 1) {
      lines.Close({});
    } else {
      lines.DropOpen();
    }
  }
}

bool MakeValid::FillByWalks(const Noding& noding) {
  if (!_noder.Split(_lines, noding, _pieces) || !_graph.Build(_pieces)) {
    return false;
  }
  const std::vector<uint8_t> all(_graph.HalfCount(), 1);
  _walks.Find(_graph, all);
  _parts.Find(_graph);
  _distances.assign(_walks.Starts().size(), LineGraph::kNone);
  for (const auto& part : _parts.All()) {
    const auto around = _parts.Around(part);
    const auto outer = _walks.Of(part.outer);
    _distances[outer] =
      around == LineGraph::kNone ? 0 : _distances[_walks.Of(around)];
    _queue.assign(1, outer);
    for (size_t at = 0; at != _queue.size(); ++at) {
      const auto walk = _queue[at];
      const auto start = _walks.Starts()[walk];
      auto half = start;
      do {
        const auto across = _walks.Of(LineGraph::Twin(half));
        if (_distances[across] == LineGraph::kNone) {
          _distances[across] = _distances[walk] + 1;
          _queue.push_back(across);
        }
        half = _graph.NextOnFace(half, all);
      } while (half != start);
    }
  }
  const auto is_inside = [&](uint32_t half) {
    return _distances[_walks.Of(half)] % 2 != 0;
  };
  _in_area.resize(_graph.HalfCount());
  _lines.Clear(_pieces.HasZ());
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    const auto twin = LineGraph::Twin(half);
    _in_area[half] = is_inside(half) && !is_inside(twin);
    if (LineGraph::IsForward(half) && is_inside(half) == is_inside(twin)) {
      _graph.AddVertices(half, _lines);
      _lines.Close({});
    }
  }
  if (!_rings.Build(_graph, _in_area)) {
    return false;
  }
  _rings.AddTo(_result);
  _merger.Merge(_lines, /*is_directed=*/false, _result.Lines());
  return true;
}

void MakeValid::AddAreasOfLines() {
  LineSet rings;
  rings.Clear(_shape.HasZ());
  auto bounds = Box::Nothing();
  for (const auto& run : _shape.Runs()) {
    const auto first = rings.VertexCount();
    AddFinite(_shape, run, rings);
    if (rings.OpenSize() == 1) {
      _result.Points().Add(rings.At(first), rings.ZAt(first));
    }
    if (rings.OpenSize() < 2) {
      rings.DropOpen();
      continue;
    }
    rings.AddUnlessRepeated(rings.At(first), rings.ZAt(first));
    for (auto at = first; at != rings.VertexCount(); ++at) {
      bounds.Add(rings.At(at));
    }
    rings.Close({});
  }
  if (rings.Lines().empty()) {
    return;
  }
  const bool is_filled = TryNodings(0, bounds, [&](const Noding& noding) {
    _lines = rings;
    return FillByWalks(noding);
  });
  SDB_ENSURE(is_filled, kNotNoded);
}

void MakeValid::AddAreasOfRings() {
  ShapeLayers parts;
  PlaneResult step;
  const auto fill = [&](const Run& run, PlaneShape& filled) {
    PlaneShapeZ ring;
    ring.Begin({duckdb::GeometryType::POLYGON, _result.Axes()}, 1);
    LineSet line;
    line.Clear(_shape.HasZ());
    AddFinite(_shape, run, line);
    if (line.OpenSize() != 0) {
      ring.Part(PlaneResult::VerticesOf(line, 0, line.VertexCount()));
    }
    ring.End();
    if (ring.IsEmpty() || ring.Runs()[0].size < 4) {
      return;
    }
    const bool is_filled = _dissolver.Fill(ring, step);
    SDB_ENSURE(is_filled, kNotNoded);
    step.Write(filled, PartOrder::AreasLinesPoints);
  };
  ForEachPolygon(_shape.Runs(), [&](std::span<const Run> rings) {
    PlaneShapeZ shell;
    fill(rings[0], shell);
    if (shell.IsEmpty()) {
      if (_keeps_collapsed) {
        LineSet line;
        line.Clear(_shape.HasZ());
        AddFinite(_shape, rings[0], line);
        const auto size = line.OpenSize();
        if (size != 0) {
          parts.Begin({size == 1 ? duckdb::GeometryType::POINT
                                 : duckdb::GeometryType::LINESTRING,
                       _result.Axes()},
                      1);
          parts.Part(PlaneResult::VerticesOf(line, 0, size));
          parts.End();
        }
      }
      return true;
    }
    PlaneShapeZ holes;
    for (const auto& run : rings.subspan(1)) {
      PlaneShapeZ hole;
      fill(run, hole);
      if (hole.IsEmpty()) {
        continue;
      }
      _overlay.ComputePair(OverlayKind::Intersection, shell, hole, 0, step);
      const bool meets = !step.IsEmpty();
      step.Clear(hole.HasZ());
      step.Add(hole, hole.Runs());
      if (meets) {
        step.Write(holes, PartOrder::AreasLinesPoints);
      } else {
        step.Write(parts, PartOrder::AreasLinesPoints);
      }
    }
    if (holes.IsEmpty()) {
      step.Clear(shell.HasZ());
      step.Add(shell, shell.Runs());
    } else {
      PlaneShapeZ united;
      _overlay.UniteAreas(holes, 0, step);
      step.Write(united, PartOrder::AreasLinesPoints);
      _overlay.ComputePair(OverlayKind::Difference, shell, united, 0, step);
    }
    step.Write(parts, PartOrder::AreasLinesPoints);
    return true;
  });
  const bool has_z = _result.HasZ();
  _overlay.UniteLayers(parts, 0, /*splits_areas=*/true, _result);
  if (has_z) {
    _result.AddZ();
  }
}

void MakeValid::Write(duckdb::GeometryShape shape) {
  using enum duckdb::GeometryType;
  const auto kinds = _result.Kinds();
  const bool is_multi = shape.type == MULTIPOINT ||
                        shape.type == MULTILINESTRING ||
                        shape.type == MULTIPOLYGON;
  if (kinds == 0) {
    _writer.Empty(shape);
    return;
  }
  const auto grouping =
    kinds == 1 && is_multi ? Grouping::Always : Grouping::Many;
  if (kinds > 1) {
    _writer.Begin({GEOMETRYCOLLECTION, _result.Axes()}, kinds);
  }
  if (_shape.HasAreas()) {
    _result.WritePolygons(_writer, grouping);
    _result.WriteLines(_writer, grouping);
    _result.WritePoints(_writer, grouping);
  } else {
    _result.WritePoints(_writer, grouping);
    _result.WriteLines(_writer, grouping);
  }
  if (kinds > 1) {
    _writer.End();
  }
}

void MakeValid::Repair(duckdb::GeometryShape shape) {
  _result.Clear(duckdb::HasZ(shape.vertex));
  const auto flaw = _validity.Check(_shape);
  if (!flaw) {
    _result.Add(_shape, _shape.Runs());
  } else if (_shape.HasPoints()) {
    AddPoints();
  } else if (_shape.HasLines()) {
    AddLines();
  } else if (_method == RepairMethod::Linework) {
    AddAreasOfLines();
  } else {
    AddAreasOfRings();
  }
  Write(shape);
}

duckdb::string_t MakeValid::Compute(const GeometryRow& row, RepairMethod method,
                                    bool keeps_collapsed) {
  if (_validity.IsValid(row, /*allows_inverted=*/false)) {
    row.Read(_writer);
    return _writer.Finish();
  }
  _method = method;
  _keeps_collapsed = keeps_collapsed;
  row.Read(ElementSink{_writer, _shape,
                       [&](duckdb::GeometryShape shape) { Repair(shape); }});
  return _writer.Finish();
}

}  // namespace irs::geo
