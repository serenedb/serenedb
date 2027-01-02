////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/polygonizer.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <tuple>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

void Polygonizer::Read(const LineSet& lines) {
  _is_noded = _noder.Split(lines, Noding{}, _pieces) &&
              _pieces.Lines().size() == lines.Lines().size() &&
              _pieces.VertexCount() == lines.VertexCount();
  if (_is_noded || !_graph.Build(lines)) {
    auto bounds = Box::Nothing();
    for (uint32_t at = 0; at != lines.VertexCount(); ++at) {
      bounds.Add(lines.At(at));
    }
    _is_noded = TryNodings(0, bounds, [&](const Noding& noding) {
      return _noder.Split(lines, noding, _pieces) && _graph.Build(_pieces);
    });
    SDB_ENSURE(_is_noded, kNotNoded);
  }
  _kept.assign(_graph.HalfCount(), 1);
  DropOpenLines(_graph, _kept);
  _faces.BuildFaces(_graph, _kept);
}

bool Polygonizer::IsValid(uint32_t ring) {
  return _is_noded || _validity.IsValidRing(_faces.VerticesOf(ring));
}

void Polygonizer::AddFace(const RingBuilder::Polygon& polygon,
                          PlaneResult& result) {
  uint32_t rings = 1;
  _faces.AddRing(polygon.shell, result);
  for (const auto hole : _faces.HolesOf(polygon)) {
    if (IsValid(hole)) {
      _faces.AddRing(hole, result);
      ++rings;
    }
  }
  result.ClosePolygon(rings);
}

void Polygonizer::AddFaces(PlaneResult& result) {
  struct Placed {
    std::array<double, 4> place;
    const RingBuilder::Polygon* polygon;
  };
  std::vector<Placed> polygons;
  for (const auto& polygon : _faces.Polygons()) {
    if (IsValid(polygon.shell)) {
      const auto& [low, high] = _faces.BoxOf(polygon.shell);
      polygons.push_back({{low.x, low.y, high.y, high.x}, &polygon});
    }
  }
  ordering::UnstableSort(
    std::span{polygons}, [](const Placed& left, const Placed& right) {
      return left.place != right.place ? left.place < right.place
                                       : left.polygon < right.polygon;
    });
  for (const auto& [place, polygon] : polygons) {
    AddFace(*polygon, result);
  }
}

void Polygonizer::AddArea(PlaneResult& result) {
  struct Ring {
    uint32_t polygon = LineGraph::kNone;
    uint32_t halves = 0;
    uint32_t across = LineGraph::kNone;
    bool has_one_across = true;
  };
  enum class Included : uint8_t {
    Unknown,
    No,
    Yes,
  };
  std::vector<Ring> rings(_faces.Rings().Lines().size());
  const auto polygons = _faces.Polygons();
  for (uint32_t at = 0; at != polygons.size(); ++at) {
    if (!IsValid(polygons[at].shell)) {
      continue;
    }
    rings[polygons[at].shell].polygon = at;
    for (const auto hole : _faces.HolesOf(polygons[at])) {
      rings[hole].polygon = at;
    }
  }
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (_kept[half] == 0) {
      continue;
    }
    auto& ring = rings[_faces.RingOf(half)];
    const auto across = _faces.RingOf(LineGraph::Twin(half));
    ring.has_one_across &= ring.halves == 0 || ring.across == across;
    ring.across = across;
    ++ring.halves;
  }
  const auto parent_of = [&](uint32_t polygon) {
    const auto& shell = rings[polygons[polygon].shell];
    const auto& across = rings[shell.across];
    const bool fills_hole = shell.has_one_across &&
                            across.halves == shell.halves &&
                            _faces.Rings().Lines()[shell.across].source.is_hole;
    return fills_hole ? across.polygon : LineGraph::kNone;
  };
  std::vector<Included> included(polygons.size(), Included::Unknown);
  std::vector<uint32_t> open;
  for (uint32_t start = 0; start != polygons.size(); ++start) {
    if (rings[polygons[start].shell].polygon == LineGraph::kNone) {
      included[start] = Included::No;
      continue;
    }
    auto at = start;
    while (at != LineGraph::kNone && included[at] == Included::Unknown) {
      open.push_back(at);
      at = parent_of(at);
    }
    bool is_in = at == LineGraph::kNone || included[at] == Included::No;
    for (; !open.empty(); open.pop_back()) {
      included[open.back()] = is_in ? Included::Yes : Included::No;
      is_in = !is_in;
    }
  }
  PlaneResult faces;
  faces.Clear(_graph.Pieces().HasZ());
  for (uint32_t at = 0; at != polygons.size(); ++at) {
    if (included[at] == Included::Yes) {
      AddFace(polygons[at], faces);
    }
  }
  PlaneShape shape{Heights::Keep};
  faces.Write(shape, PartOrder::AreasLinesPoints);
  if (!shape.IsEmpty()) {
    _dissolver.Unite(shape, -1, result);
  }
}

}  // namespace irs::geo
