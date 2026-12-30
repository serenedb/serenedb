////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2019-2020 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/line_graph.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/geo/orientation.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

LineGraph::Spoke LineGraph::SpokeOf(uint32_t half) const noexcept {
  const auto& edge = EdgeOf(half);
  return IsForward(half)
           ? Spoke{_pieces->At(edge.first), _pieces->At(edge.first + 1), half}
           : Spoke{_pieces->At(edge.Last()), _pieces->At(edge.Last() - 1),
                   half};
}

bool LineGraph::IsCanonical(uint32_t half) const noexcept {
  const auto& edge = EdgeOf(half);
  const auto start = _pieces->At(edge.first);
  const auto end = _pieces->At(edge.Last());
  const bool forward =
    start != end ? start < end
                 : _pieces->At(edge.first + 1) < _pieces->At(edge.Last() - 1);
  return forward == IsForward(half);
}

bool LineGraph::Merge(uint32_t into, uint32_t half) {
  auto& edge = _edges[into / 2];
  const auto& merged = _edges[half / 2];
  if (edge.size != merged.size) {
    return false;
  }
  _has_merged = true;
  _is_merged[half / 2] = 1;
  const bool same_way = IsForward(into) == IsForward(half);
  for (size_t input = 0; input != edge.claims.size(); ++input) {
    auto& claim = edge.claims[input];
    const auto& added = merged.claims[input];
    const auto is_shell = [](const EdgeClaim& one) {
      return one.kind == EdgeClaim::Kind::Area && !one.is_hole;
    };
    claim.is_hole = !is_shell(claim) && !is_shell(added);
    claim.kind = std::max(claim.kind, added.kind);
    claim.area_on_right +=
      same_way ? added.area_on_right : -added.area_on_right;
    claim.grows_right |= same_way ? added.grows_right : added.grows_left;
    claim.grows_left |= same_way ? added.grows_left : added.grows_right;
  }
  return true;
}

bool LineGraph::OrderAround(std::span<Spoke> spokes) {
  if (spokes.size() == 1) {
    return true;
  }
  const auto origin = spokes[0].origin;
  absl::c_sort(spokes, [&](const Spoke& left, const Spoke& right) {
    const auto order = CompareAngles(origin, left.toward, right.toward);
    return order != 0 ? order < 0 : left.half < right.half;
  });
  const auto* first = &spokes.front();
  for (const auto& spoke : spokes.subspan(1)) {
    if (first->toward != spoke.toward) {
      if (CompareAngles(origin, first->toward, spoke.toward) == 0) {
        return false;
      }
      first = &spoke;
      continue;
    }
    const bool merges = IsCanonical(spoke.half);
    if (merges != IsCanonical(first->half) ||
        (merges && !Merge(first->half, spoke.half))) {
      return false;
    }
  }
  return true;
}

void LineGraph::Compact(bool drops_inner) {
  auto& renumbered = _node_of;
  renumbered.resize(_edges.size());
  uint32_t kept = 0;
  const auto is_inner = [](const EdgeClaim& claim) {
    return claim.area_on_right == 0 && !claim.grows_right && !claim.grows_left;
  };
  for (uint32_t at = 0; at != _edges.size(); ++at) {
    if (_is_merged[at] != 0 ||
        (drops_inner && is_inner(_edges[at].claims[0]))) {
      renumbered[at] = kNone;
      continue;
    }
    _edges[kept] = _edges[at];
    renumbered[at] = kept++;
  }
  _edges.resize(kept);
  std::erase_if(_spokes, [&](Spoke& spoke) {
    const auto edge = renumbered[spoke.half / 2];
    if (edge == kNone) {
      return true;
    }
    spoke.half = 2 * edge + spoke.half % 2;
    return false;
  });
}

bool LineGraph::Build(const LineSet& pieces, bool drops_inner) {
  _pieces = &pieces;
  _edges.clear();
  _has_merged = false;
  for (const auto& piece : pieces.Lines()) {
    GraphEdge edge{.first = piece.first,
                   .size = piece.size,
                   .first_shared = piece.first_shared,
                   .claims = {}};
    auto& claim = edge.claims[piece.source.input];
    claim = {.area_on_right = piece.source.area_on_right,
             .kind = piece.source.is_ring ? EdgeClaim::Kind::Area
                                          : EdgeClaim::Kind::Line,
             .is_hole = piece.source.is_hole,
             .grows_right = piece.source.grows_right};
    const bool returns =
      piece.size == 3 && pieces.At(piece.first) == pieces.At(piece.Last());
    if (returns) {
      edge.size = 2;
      edge.first_shared = 0;
      _edges.push_back(edge);
      ++edge.first;
    }
    _edges.push_back(edge);
  }
  _is_merged.assign(_edges.size(), 0);
  _spokes.clear();
  _spokes.reserve(2 * _edges.size());
  for (uint32_t half = 0; half != HalfCount(); ++half) {
    _spokes.push_back(SpokeOf(half));
  }
  ordering::UnstableSort(std::span{_spokes},
                         [](const Spoke& left, const Spoke& right) {
                           return left.origin < right.origin;
                         });
  const auto for_each_node = [&](auto&& on_node) {
    for (size_t at = 0; at != _spokes.size();) {
      auto end = at + 1;
      while (end != _spokes.size() &&
             _spokes[end].origin == _spokes[at].origin) {
        ++end;
      }
      if (!on_node(std::span{_spokes}.subspan(at, end - at))) {
        return false;
      }
      at = end;
    }
    return true;
  };
  if (!for_each_node(
        [&](std::span<Spoke> spokes) { return OrderAround(spokes); })) {
    return false;
  }
  if (_has_merged) {
    Compact(drops_inner);
  }
  _nodes.assign(1, 0);
  _around.resize(_spokes.size());
  _next.resize(_spokes.size());
  _node_of.resize(_spokes.size());
  return for_each_node([&](std::span<const Spoke> spokes) {
    const auto first = _nodes.back();
    for (uint32_t at = 0; at != spokes.size(); ++at) {
      const auto half = spokes[at].half;
      _around[first + at] = half;
      _next[half] = spokes[at + 1 == spokes.size() ? 0 : at + 1].half;
      _node_of[half] = NodeCount();
    }
    _nodes.push_back(first + static_cast<uint32_t>(spokes.size()));
    return true;
  });
}

void LineGraph::AddVertices(uint32_t half, uint32_t from, uint32_t end,
                            LineSet& to) const {
  const auto& edge = EdgeOf(half);
  const auto* zs = _pieces->Zs();
  if (IsForward(half)) {
    const auto first = edge.first + from;
    to.Add(_pieces->Xs() + first, _pieces->Ys() + first, zs ? zs + first : zs,
           end - from);
    return;
  }
  for (auto at = from; at != end; ++at) {
    const auto vertex = edge.Last() - at;
    to.Add(_pieces->At(vertex), _pieces->ZAt(vertex));
  }
}

void LineGraph::AddVertices(uint32_t half, LineSet& to) const {
  AddVertices(half, to.OpenSize() == 0 ? 0 : 1, EdgeOf(half).size, to);
}

namespace {

void DropDangles(const LineGraph& graph, std::vector<uint8_t>& kept) {
  const auto only_of = [&](uint32_t start) {
    auto only = LineGraph::kNone;
    auto half = start;
    do {
      if (kept[half] != 0) {
        if (only != LineGraph::kNone) {
          return LineGraph::kNone;
        }
        only = half;
      }
      half = graph.NextAround(half);
    } while (half != start);
    return only;
  };
  for (uint32_t half = 0; half != graph.HalfCount(); ++half) {
    if (kept[half] == 0) {
      continue;
    }
    auto dangle = only_of(half);
    while (dangle != LineGraph::kNone) {
      const auto twin = LineGraph::Twin(dangle);
      kept[dangle] = 0;
      kept[twin] = 0;
      dangle = only_of(twin);
    }
  }
}

}  // namespace

void FaceWalks::Find(const LineGraph& graph, std::span<const uint8_t> kept) {
  _walk_of.assign(graph.HalfCount(), LineGraph::kNone);
  _starts.clear();
  for (uint32_t start = 0; start != graph.HalfCount(); ++start) {
    if (kept[start] == 0 || _walk_of[start] != LineGraph::kNone) {
      continue;
    }
    const auto walk = static_cast<uint32_t>(_starts.size());
    _starts.push_back(start);
    auto half = start;
    do {
      _walk_of[half] = walk;
      half = graph.NextOnFace(half, kept);
    } while (half != start);
  }
}

void DropOpenLines(const LineGraph& graph, std::vector<uint8_t>& kept) {
  DropDangles(graph, kept);
  FaceWalks walks;
  walks.Find(graph, kept);
  for (uint32_t half = 0; half != graph.HalfCount(); half += 2) {
    const auto twin = LineGraph::Twin(half);
    if (kept[half] != 0 && walks.Of(half) == walks.Of(twin)) {
      kept[half] = 0;
      kept[twin] = 0;
    }
  }
}

bool RingBuilder::LinkAround(const LineGraph& graph,
                             std::span<const uint8_t> in_area, uint32_t half) {
  const auto start = graph.NextAround(half);
  auto out = start;
  auto incoming = LineGraph::kNone;
  bool finds_incoming = true;
  do {
    if (incoming != LineGraph::kNone && _next[incoming] != LineGraph::kNone) {
      return true;
    }
    const auto twin = LineGraph::Twin(out);
    if (finds_incoming) {
      if (in_area[twin] != 0) {
        incoming = twin;
        finds_incoming = false;
      }
    } else if (in_area[out] != 0) {
      _next[incoming] = out;
      finds_incoming = true;
    }
    out = graph.NextAround(out);
  } while (out != start);
  return finds_incoming;
}

bool RingBuilder::Trace(uint32_t start, uint32_t ring) {
  auto half = start;
  do {
    if (half == LineGraph::kNone || _ring_of[half] == ring) {
      return false;
    }
    _ring_of[half] = ring;
    half = _next[half];
  } while (half != start);
  return true;
}

bool RingBuilder::LinkSmall(const LineGraph& graph, uint32_t start,
                            uint32_t ring) {
  auto half = start;
  do {
    auto open = half;
    auto out = graph.NextAround(half);
    bool linked = false;
    do {
      const auto twin = LineGraph::Twin(out);
      if (_ring_of[twin] == ring && _next_small[twin] != LineGraph::kNone) {
        linked = true;
        break;
      }
      if (open == LineGraph::kNone) {
        open = _ring_of[out] == ring ? out : LineGraph::kNone;
      } else if (_ring_of[twin] == ring) {
        _next_small[twin] = open;
        open = LineGraph::kNone;
      }
      out = graph.NextAround(out);
    } while (out != half);
    if (!linked && open != LineGraph::kNone) {
      return false;
    }
    half = _next[half];
  } while (half != start);
  return true;
}

bool RingBuilder::AddRing(const LineGraph& graph, uint32_t start,
                          bool starts_shared) {
  const auto ring = static_cast<uint32_t>(_rings.Lines().size());
  const auto& first = graph.EdgeOf(start);
  const auto skipped =
    starts_shared && !LineGraph::IsForward(start) && first.first_shared != 0
      ? first.size - 1 - first.first_shared
      : 0;
  auto half = start;
  do {
    if (half == LineGraph::kNone || _small_of[half] == ring) {
      return false;
    }
    _small_of[half] = ring;
    if (half == start) {
      graph.AddVertices(half, skipped, first.size, _rings);
    } else {
      graph.AddVertices(half, _rings);
    }
    half = _next_small[half];
  } while (half != start);
  if (skipped != 0) {
    graph.AddVertices(start, 1, skipped + 1, _rings);
  }
  const auto size = _rings.OpenSize();
  const auto at = _rings.VertexCount() - size;
  const bool is_hole = IsCounterClockwise(
    size, [&](uint32_t vertex) { return _rings.At(at + vertex); });
  const auto xs =
    codecs::numeric::FloatBoundsOf<double>(_rings.Xs() + at, size);
  const auto ys =
    codecs::numeric::FloatBoundsOf<double>(_rings.Ys() + at, size);
  _boxes.push_back({{xs.lo, ys.lo}, {xs.hi, ys.hi}});
  _rings.Close({.is_ring = true, .is_hole = is_hole});
  return true;
}

bool RingBuilder::Holds(uint32_t shell, uint32_t hole) {
  const auto ring = _shells[shell];
  const auto& box = _boxes[ring];
  const auto& other = _boxes[hole];
  if (!(other.low.x > box.low.x && other.high.x < box.high.x &&
        other.low.y > box.low.y && other.high.y < box.high.y)) {
    return false;
  }
  const auto& own = _rings.Lines()[ring];
  const auto& line = _rings.Lines()[hole];
  const Run run{.box = box,
                .first = own.first,
                .size = own.size,
                .element = 0,
                .polygonal = 0,
                .role = Role::Shell};
  for (auto at = line.first; at != line.first + line.size; ++at) {
    const auto location =
      _locators[shell]
        .Locate({&run, 1}, _rings.Xs(), _rings.Ys(), box, _rings.At(at))
        .Merged();
    if (location != Location::Boundary) {
      return location == Location::Interior;
    }
  }
  return false;
}

void RingBuilder::AddRing(uint32_t ring, PlaneResult& result) const {
  const auto& line = _rings.Lines()[ring];
  auto& to = result.Rings();
  to.Add(_rings.Xs() + line.first, _rings.Ys() + line.first,
         _rings.Zs() ? _rings.Zs() + line.first : nullptr, line.size);
  to.Close(line.source);
}

Vertices RingBuilder::VerticesOf(uint32_t ring) const noexcept {
  const auto& line = _rings.Lines()[ring];
  return PlaneResult::VerticesOf(_rings, line.first, line.size);
}

void RingBuilder::AddTo(PlaneResult& result) const {
  for (const auto& polygon : _polygons) {
    AddRing(polygon.shell, result);
    for (const auto hole : HolesOf(polygon)) {
      AddRing(hole, result);
    }
    result.ClosePolygon(polygon.holes + 1);
  }
}

bool RingBuilder::PlaceHoles(bool are_faces) {
  if (_free_holes.empty()) {
    return true;
  }
  _tree.Clear();
  for (uint32_t at = 0; at != _shells.size(); ++at) {
    _tree.Add(at, _boxes[_shells[at]]);
  }
  _tree.Finish();
  _locators.assign(_shells.size(), {});
  for (const auto hole : _free_holes) {
    const auto& box = _boxes[hole];
    auto found = LineGraph::kNone;
    _tree.ForEachLeaf(
      _open, [&](const Box& other) { return other.Covers(box); },
      [&](const EdgeTree::Leaf& leaf) {
        const auto shell = _shells[leaf.run];
        if ((found == LineGraph::kNone ||
             _boxes[_shells[found]].Covers(_boxes[shell])) &&
            Holds(leaf.run, hole)) {
          found = leaf.run;
        }
      });
    if (found != LineGraph::kNone) {
      _placed.push_back({found, hole});
    } else if (!are_faces) {
      return false;
    }
  }
  return true;
}

void RingBuilder::Clear(const LineGraph& graph) {
  for (auto* links : {&_next, &_next_small, &_ring_of, &_small_of}) {
    links->assign(graph.HalfCount(), LineGraph::kNone);
  }
  _rings.Clear(graph.Pieces().HasZ());
  _boxes.clear();
  _shells.clear();
  _free_holes.clear();
  _placed.clear();
  _polygons.clear();
  _holes.clear();
  _starts.clear();
}

bool RingBuilder::Build(const LineGraph& graph,
                        std::span<const uint8_t> in_area) {
  Clear(graph);
  for (uint32_t half = 0; half != graph.HalfCount(); ++half) {
    if (in_area[half] != 0 && !LinkAround(graph, in_area, half)) {
      return false;
    }
  }
  return Assemble(graph, in_area, /*are_faces=*/false);
}

bool RingBuilder::BuildFaces(const LineGraph& graph,
                             std::span<const uint8_t> kept) {
  Clear(graph);
  for (uint32_t half = 0; half != graph.HalfCount(); ++half) {
    if (kept[half] != 0) {
      _next[half] = graph.NextOnFace(half, kept);
    }
  }
  return Assemble(graph, kept, /*are_faces=*/true);
}

bool RingBuilder::Assemble(const LineGraph& graph,
                           std::span<const uint8_t> wanted, bool are_faces) {
  for (uint32_t half = 0; half != graph.HalfCount(); ++half) {
    if (wanted[half] != 0 && _ring_of[half] == LineGraph::kNone) {
      if (!Trace(half, static_cast<uint32_t>(_starts.size()))) {
        return false;
      }
      _starts.push_back(half);
    }
  }
  for (uint32_t ring = 0; ring != _starts.size(); ++ring) {
    const auto start = _starts[ring];
    if (!LinkSmall(graph, start, ring)) {
      return false;
    }
    const auto first = static_cast<uint32_t>(_rings.Lines().size());
    auto half = start;
    do {
      if (_small_of[half] == LineGraph::kNone &&
          !AddRing(graph, half, half == start)) {
        return false;
      }
      half = _next[half];
    } while (half != start);
    const auto end = static_cast<uint32_t>(_rings.Lines().size());
    const auto shell = static_cast<uint32_t>(_shells.size());
    for (auto at = first; at != end; ++at) {
      if (!_rings.Lines()[at].source.is_hole) {
        _shells.push_back(at);
      }
    }
    const auto shells = _shells.size() - shell;
    if (shells > 1 && !are_faces) {
      return false;
    }
    for (auto at = first; at != end; ++at) {
      if (!_rings.Lines()[at].source.is_hole) {
        continue;
      }
      if (shells == 1) {
        _placed.push_back({shell, at});
      } else {
        _free_holes.push_back(at);
      }
    }
  }
  if (!PlaceHoles(are_faces)) {
    return false;
  }
  absl::c_stable_sort(_placed, [](const Hole& left, const Hole& right) {
    return left.shell < right.shell;
  });
  size_t next = 0;
  for (uint32_t at = 0; at != _shells.size(); ++at) {
    const auto first = static_cast<uint32_t>(_holes.size());
    for (; next != _placed.size() && _placed[next].shell == at; ++next) {
      _holes.push_back(_placed[next].ring);
    }
    _polygons.push_back(
      {.shell = _shells[at],
       .first_hole = first,
       .holes = static_cast<uint32_t>(_holes.size()) - first});
  }
  return true;
}

}  // namespace irs::geo
