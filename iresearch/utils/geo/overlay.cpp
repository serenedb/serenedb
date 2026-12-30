////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2019 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/overlay.hpp"

#include <absl/algorithm/container.h>

#include <cmath>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/validity.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

Box Grown(const Box& box, const Noding& noding) noexcept {
  const auto width = box.high.x - box.low.x;
  const auto height = box.high.y - box.low.y;
  const auto by = [&] {
    if (noding.kind == Noding::Kind::Grid) {
      return 3 * noding.size;
    }
    const auto least = std::min(width, height);
    return 0.1 * (least > 0 ? least : std::max(width, height));
  }();
  return box.Grown(by);
}

bool Covers(const PlaneShape& shape, const Point& point) {
  if (shape.HasAreas()) {
    return shape.Locate(point) != Location::Exterior;
  }
  bool found = false;
  std::vector<EdgeTree::Node> open;
  shape.Tree().ForEachLeaf(
    open, [&](const Box& box) { return !found && box.Covers(point); },
    [&](const EdgeTree::Leaf& leaf) {
      for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
        const auto from = shape.At(at);
        const auto to = shape.At(at + 1);
        found |= Box::Of(from, to).Covers(point) && Side(from, to, point) == 0;
      }
    });
  return found;
}

void FillHeights(std::span<const PlaneShape* const> known,
                 PlaneResult& result) {
  if (!result.HasZ()) {
    return;
  }
  constexpr size_t kCells = 3;
  struct Cell {
    double sum = 0;
    uint32_t count = 0;
  };
  std::array<Cell, kCells * kCells> cells;
  auto bounds = Box::Nothing();
  for (const auto* shape : known) {
    bounds.Add(shape->Bounds());
  }
  const auto cell_of = [&](const Point& point) -> Cell& {
    const auto part = [](double at, double low, double high) -> size_t {
      const auto size = (high - low) / kCells;
      return size > 0
               ? static_cast<size_t>(std::clamp(
                   (at - low) / size, 0.0, static_cast<double>(kCells - 1)))
               : 0;
    };
    return cells[part(point.x, bounds.low.x, bounds.high.x) * kCells +
                 part(point.y, bounds.low.y, bounds.high.y)];
  };
  for (const auto* shape : known) {
    if (!shape->HasZ()) {
      continue;
    }
    for (uint32_t at = 0; at != shape->VertexCount(); ++at) {
      if (const auto z = shape->ZAt(at); !std::isnan(z)) {
        auto& cell = cell_of(shape->At(at));
        cell.sum += z;
        ++cell.count;
      }
    }
  }
  double sum = 0;
  uint32_t count = 0;
  for (const auto& cell : cells) {
    if (cell.count != 0) {
      sum += cell.sum / cell.count;
      ++count;
    }
  }
  if (count == 0) {
    return;
  }
  for (auto* lines : {&result.Rings(), &result.Lines(), &result.Points()}) {
    for (uint32_t at = 0; at != lines->VertexCount(); ++at) {
      if (std::isnan(lines->ZAt(at))) {
        const auto& cell = cell_of(lines->At(at));
        lines->SetZ(at, cell.count != 0 ? cell.sum / cell.count : sum / count);
      }
    }
  }
}

}  // namespace

bool EdgeOverlay::IsInResult(OverlayKind kind, Where left,
                             Where right) noexcept {
  const bool in_left = left == Where::Inside;
  const bool in_right = right == Where::Inside;
  switch (kind) {
    case OverlayKind::Intersection:
      return in_left && in_right;
    case OverlayKind::Union:
      return in_left || in_right;
    case OverlayKind::Difference:
      return in_left && !in_right;
    case OverlayKind::SymmetricDifference:
      return in_left != in_right;
  }
  SDB_UNREACHABLE();
}

EdgeOverlay::Where EdgeOverlay::RightOf(uint32_t half,
                                        size_t input) const noexcept {
  const auto& view = _views[half / 2][input];
  if (view.kind != View::Kind::Boundary) {
    return view.on;
  }
  return LineGraph::IsForward(half) ? view.right : view.left;
}

EdgeOverlay::Where EdgeOverlay::LeftOf(uint32_t half,
                                       size_t input) const noexcept {
  return RightOf(LineGraph::Twin(half), input);
}

void EdgeOverlay::FindClip(OverlayKind kind, const Noding& noding) {
  _clip.reset();
  if (!_shapes[1] ||
      (kind != OverlayKind::Intersection && kind != OverlayKind::Difference)) {
    return;
  }
  auto target = Grown(_shapes[0]->Bounds(), noding);
  if (kind == OverlayKind::Intersection) {
    const auto other = Grown(_shapes[1]->Bounds(), noding);
    target = {{std::max(target.low.x, other.low.x),
               std::max(target.low.y, other.low.y)},
              {std::min(target.high.x, other.high.x),
               std::min(target.high.y, other.high.y)}};
  }
  _clip = target;
  for (const auto* shape : _shapes) {
    _near.clear();
    if (shape->HasTree()) {
      AddNearThroughTree(*shape, target);
    } else {
      for (uint32_t at = 0; at != shape->Runs().size(); ++at) {
        AddNearEdges(*shape, at, target);
      }
    }
    for (const auto& [edge, run] : _near) {
      if (shape->Runs()[run].IsRing()) {
        _clip->Add(Box::Of(shape->At(edge), shape->At(edge + 1)));
      }
    }
  }
}

LineSource EdgeOverlay::SourceOf(const PlaneShape& shape, uint32_t at,
                                 uint8_t input) {
  const bool is_hole = shape.Runs()[at].role == Role::Hole;
  return {.area_on_right = shape.IsCounterClockwise(at) == is_hole ? 1 : -1,
          .input = input,
          .is_ring = true,
          .is_hole = is_hole};
}

void EdgeOverlay::AddRing(const PlaneShape& shape, uint32_t at, uint8_t input) {
  const auto& run = shape.Runs()[at];
  if (_clip && !_clip->Covers(run.box)) {
    _is_cut[input] = true;
    if (_clip->Meets(run.box)) {
      _near.clear();
      AddNearEdges(shape, at, *_clip);
      AddChains(shape, input);
    }
    return;
  }
  _lines.Add(shape.Xs() + run.first, shape.Ys() + run.first,
             shape.Zs() ? shape.Zs() + run.first : nullptr, run.size);
  if (_lines.OpenSize() == 2 &&
      shape.At(run.first) == shape.At(run.first + 1)) {
    _lines.DropOpen();
  } else {
    _lines.Close(SourceOf(shape, at, input));
  }
}

void EdgeOverlay::AddNearEdges(const PlaneShape& shape, uint32_t run,
                               uint32_t first, uint32_t edges, const Box& box) {
  for (auto edge = first; edge != first + edges; ++edge) {
    const auto from = shape.At(edge);
    const auto to = shape.At(edge + 1);
    if (from != to && box.Meets(Box::Of(from, to))) {
      _near.push_back({.edge = edge, .run = run});
    }
  }
}

void EdgeOverlay::AddNearEdges(const PlaneShape& shape, uint32_t at,
                               const Box& box) {
  const auto& run = shape.Runs()[at];
  if (run.role != Role::Point && box.Meets(run.box)) {
    AddNearEdges(shape, at, run.first, run.size - 1, box);
  }
}

void EdgeOverlay::AddNearThroughTree(const PlaneShape& shape, const Box& box) {
  shape.Tree().ForEachLeaf(
    _open_nodes, [&](const Box& part) { return part.Meets(box); },
    [&](const EdgeTree::Leaf& leaf) {
      AddNearEdges(shape, leaf.run, leaf.first, leaf.edges, box);
    });
}

void EdgeOverlay::AddChains(const PlaneShape& shape, uint8_t input) {
  const auto add = [&](uint32_t vertex) {
    _lines.Add(shape.At(vertex), shape.ZAt(vertex));
  };
  for (size_t at = 0; at != _near.size(); ++at) {
    const auto& [edge, run] = _near[at];
    if (_lines.OpenSize() == 0) {
      add(edge);
    }
    add(edge + 1);
    if (at + 1 == _near.size() || _near[at + 1].edge != edge + 1 ||
        _near[at + 1].run != run) {
      _lines.Close(SourceOf(shape, run, input));
    }
  }
}

void EdgeOverlay::AddThroughTree(const PlaneShape& shape, uint8_t input) {
  _is_cut[input] = true;
  _near.clear();
  AddNearThroughTree(shape, *_clip);
  ordering::UnstableSort(std::span{_near},
                         [](const EdgeAt& left, const EdgeAt& right) {
                           return left.edge < right.edge;
                         });
  AddChains(shape, input);
}

void EdgeOverlay::AddLine(const PlaneShape& shape, const Run& run,
                          uint8_t input) {
  constexpr uint32_t kFewVertices = 20;
  if (_clip && !_clip->Meets(run.box)) {
    return;
  }
  const LineSource source{.input = input};
  const auto close = [&] {
    if (_lines.OpenSize() < 2) {
      _lines.DropOpen();
    } else {
      _lines.Close(source);
    }
  };
  const auto add = [&](uint32_t at) {
    _lines.AddUnlessRepeated(shape.At(at), shape.ZAt(at));
  };
  const auto end = run.first + run.size;
  if (!_clip || run.size <= kFewVertices || _clip->Covers(run.box)) {
    for (auto at = run.first; at != end; ++at) {
      add(at);
    }
    close();
    return;
  }
  std::optional<uint32_t> outside;
  const auto finish = [&] {
    if (_lines.OpenSize() != 0) {
      if (outside) {
        add(*outside);
        outside.reset();
      }
      close();
    }
  };
  const auto continue_with = [&](uint32_t at) {
    if (outside) {
      add(*outside);
      outside.reset();
    }
    add(at);
  };
  for (auto at = run.first; at != end; ++at) {
    const auto point = shape.At(at);
    if (_clip->Covers(point)) {
      continue_with(at);
      continue;
    }
    const bool meets = outside
                         ? _clip->Meets(Box::Of(shape.At(*outside), point))
                         : _lines.OpenSize() != 0;
    if (meets) {
      continue_with(at);
    } else {
      finish();
    }
    outside = at;
  }
  finish();
}

void EdgeOverlay::AddShape(const PlaneShape& shape, uint8_t input) {
  if (_is_area[input] && _clip && shape.HasTree() &&
      !_clip->Covers(shape.Bounds())) {
    AddThroughTree(shape, input);
    return;
  }
  for (uint32_t at = 0; at != shape.Runs().size(); ++at) {
    const auto& run = shape.Runs()[at];
    if (run.IsRing()) {
      AddRing(shape, at, input);
    } else if (run.role == Role::Line) {
      AddLine(shape, run, input);
    }
  }
}

bool EdgeOverlay::LabelAround(uint32_t node, size_t input) {
  const auto halves = _graph.Around(node);
  if (halves.size() == 1 ||
      (_is_cut[input] &&
       !_clip->Covers(_pieces.At(_graph.OriginOf(halves[0]))))) {
    return true;
  }
  size_t start = 0;
  while (start != halves.size() &&
         ViewsOf(halves[start])[input].kind != View::Kind::Boundary) {
    ++start;
  }
  if (start == halves.size()) {
    return true;
  }
  auto where = LeftOf(halves[start], input);
  for (size_t step = 1; step != halves.size(); ++step) {
    const auto at = start + step;
    const auto half = halves[at < halves.size() ? at : at - halves.size()];
    auto& view = ViewsOf(half)[input];
    const bool is_boundary = view.kind == View::Kind::Boundary;
    const auto known = is_boundary ? RightOf(half, input) : view.on;
    if (known != where && known != Where::Unknown) {
      _conflict = _pieces.At(_graph.OriginOf(half));
      return false;
    }
    if (!is_boundary) {
      view.on = where;
      continue;
    }
    where = LeftOf(half, input);
  }
  if (RightOf(halves[start], input) != where) {
    _conflict = _pieces.At(_graph.OriginOf(halves[start]));
    return false;
  }
  return true;
}

void EdgeOverlay::LabelConnected(size_t input) {
  _open.clear();
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    const auto& view = ViewsOf(half)[input];
    if ((view.kind == View::Kind::Line || view.kind == View::Kind::Collapse) &&
        view.on != Where::Unknown) {
      _open.push_back(half);
    }
  }
  while (!_open.empty()) {
    const auto half = _open.back();
    _open.pop_back();
    const auto where = ViewsOf(half)[input].on;
    if (_is_line[input] && where != Where::Outside) {
      continue;
    }
    for (auto other = _graph.NextAround(half); other != half;
         other = _graph.NextAround(other)) {
      auto& view = ViewsOf(other)[input];
      if (view.on == Where::Unknown) {
        view.on = where;
        _open.push_back(LineGraph::Twin(other));
      }
    }
  }
}

void EdgeOverlay::LabelCollapsed() {
  for (auto& views : _views) {
    for (auto& view : views) {
      if (view.on == Where::Unknown && view.kind == View::Kind::Collapse) {
        view.on = view.is_hole ? Where::Inside : Where::Outside;
      }
    }
  }
}

void EdgeOverlay::LabelApart() {
  for (uint32_t edge = 0; edge != _views.size(); ++edge) {
    for (size_t input = 0; input != 2; ++input) {
      auto& view = _views[edge][input];
      if (view.on != Where::Unknown) {
        continue;
      }
      const auto is_outside = [&](uint32_t vertex) {
        return _shapes[input]->Locate(_pieces.At(vertex)) == Location::Exterior;
      };
      const auto& own = _graph.Edges()[edge];
      const bool inside = _is_area[input] && _has_edges[input] &&
                          !is_outside(own.first) && !is_outside(own.Last());
      const auto where = inside ? Where::Inside : Where::Outside;
      view.on = where;
      view.left = where;
      view.right = where;
    }
  }
}

bool EdgeOverlay::Label() {
  for (size_t input = 0; input != 2; ++input) {
    if (!_is_area[input]) {
      continue;
    }
    for (uint32_t node = 0; node != _graph.NodeCount(); ++node) {
      if (!LabelAround(node, input)) {
        return false;
      }
    }
  }
  const auto label_connected = [&] {
    for (size_t input = 0; input != 2; ++input) {
      if (_shapes[input]) {
        LabelConnected(input);
      }
    }
  };
  label_connected();
  LabelCollapsed();
  label_connected();
  LabelApart();
  return true;
}

void EdgeOverlay::MarkAreas(OverlayKind kind) {
  _in_area.assign(_graph.HalfCount(), 0);
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    const auto& views = ViewsOf(half);
    const bool is_boundary = views[0].kind == View::Kind::Boundary ||
                             views[1].kind == View::Kind::Boundary;
    _in_area[half] =
      is_boundary && IsInResult(kind, RightOf(half, 0), RightOf(half, 1));
  }
  for (uint32_t half = 0; half != _graph.HalfCount(); half += 2) {
    if ((_in_area[half] & _in_area[half + 1]) != 0) {
      _in_area[half] = 0;
      _in_area[half + 1] = 0;
    }
  }
}

bool EdgeOverlay::IsResultLine(OverlayKind kind, bool strict, bool has_areas,
                               const Views& views) const noexcept {
  using enum View::Kind;
  const auto& [left, right] = views;
  const auto is_pair = [&](View::Kind one, View::Kind other, auto&& holds) {
    return (left.kind == one && right.kind == other && holds(left, right)) ||
           (right.kind == one && left.kind == other && holds(right, left));
  };
  if (is_pair(Boundary, NotPart,
              [](const View&, const View&) { return true; })) {
    return false;
  }
  const bool both_boundaries = left.kind == Boundary && right.kind == Boundary;
  if (strict && left.kind != Line && right.kind != Line && !both_boundaries) {
    return false;
  }
  for (const auto& view : views) {
    if (view.kind == Collapse && view.on == Where::Inside) {
      return false;
    }
  }
  if (kind != OverlayKind::Intersection) {
    if (is_pair(Collapse, NotPart, [](const View&, const View& other) {
          return other.on == Where::Inside;
        })) {
      return false;
    }
    if (has_areas && views[_is_area[0] ? 0 : 1].on == Where::Inside) {
      return false;
    }
  } else if (!strict && both_boundaries && left.right != right.right) {
    return true;
  }
  const auto where = [](const View& view) {
    return view.kind == Collapse || view.kind == Line ? Where::Inside : view.on;
  };
  return IsInResult(kind, where(left), where(right));
}

uint32_t EdgeOverlay::LinesAround(uint32_t half) const noexcept {
  uint32_t lines = 0;
  for (const auto other : _graph.Around(_graph.NodeOf(half))) {
    lines += (_flags[other / 2] & kInLine) != 0;
  }
  return lines;
}

void EdgeOverlay::AddJoinedLine(uint32_t start, PlaneResult& result) {
  auto& lines = result.Lines();
  for (auto half = start; half != LineGraph::kNone;) {
    _flags[half / 2] |= kVisited;
    _graph.AddVertices(half, lines);
    const auto twin = LineGraph::Twin(half);
    if (LinesAround(twin) != 2) {
      break;
    }
    half = LineGraph::kNone;
    for (auto other = _graph.NextAround(twin); other != twin;
         other = _graph.NextAround(other)) {
      if (_flags[other / 2] == kInLine) {
        half = other;
        break;
      }
    }
  }
  if (!LineGraph::IsForward(start)) {
    lines.ReverseOpen();
  }
  lines.Close({});
}

void EdgeOverlay::AddLines(OverlayKind kind, bool strict, bool has_areas,
                           PlaneResult& result) {
  bool found = false;
  for (uint32_t edge = 0; edge != _views.size(); ++edge) {
    if ((_in_area[2 * edge] | _in_area[2 * edge + 1]) == 0 &&
        IsResultLine(kind, strict, has_areas, _views[edge])) {
      _flags[edge] |= kInLine;
      found = true;
    }
  }
  if (!found) {
    return;
  }
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (_flags[half / 2] == kInLine && LinesAround(half) != 2) {
      AddJoinedLine(half, result);
    }
  }
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (_flags[half / 2] == kInLine) {
      AddJoinedLine(half, result);
    }
  }
}

void EdgeOverlay::AddPoints(PlaneResult& result) const {
  for (uint32_t node = 0; node != _graph.NodeCount(); ++node) {
    std::array<bool, 2> has{};
    bool is_used = false;
    for (const auto half : _graph.Around(node)) {
      is_used |= _in_area[half] != 0 || (_flags[half / 2] & kInLine) != 0;
      for (size_t input = 0; input != 2; ++input) {
        const auto kind = _views[half / 2][input].kind;
        has[input] |= kind == View::Kind::Boundary || kind == View::Kind::Line;
      }
    }
    if (!is_used && has[0] && has[1]) {
      const auto vertex = _graph.OriginOf(_graph.Around(node)[0]);
      result.Points().Add(_pieces.At(vertex), _pieces.ZAt(vertex));
    }
  }
}

bool EdgeOverlay::IsAreaPlausible(OverlayKind kind,
                                  const PlaneResult& result) const {
  if (!_shapes[1] || (!_is_area[0] && !_is_area[1])) {
    return true;
  }
  constexpr double kSlack = 0.1;
  constexpr double kNothing = 1e-10;
  const auto area = result.Area();
  const auto left = _shapes[0]->Area();
  const auto right = _shapes[1]->Area();
  auto box = _shapes[0]->Bounds();
  box.Add(_shapes[1]->Bounds());
  const auto nothing = kNothing * box.Magnitude() *
                       (box.high.x - box.low.x + box.high.y - box.low.y);
  const auto less = [&](double lesser, double larger) {
    return lesser <= larger * (1 + kSlack) + nothing;
  };
  switch (kind) {
    case OverlayKind::Intersection:
      return less(area, left) && less(area, right);
    case OverlayKind::Difference:
      return less(area, left) && less(left - right, area);
    case OverlayKind::SymmetricDifference:
      return less(area, left + right);
    case OverlayKind::Union:
      return less(left, area) && less(right, area) && less(area, left + right);
  }
  return true;
}

bool EdgeOverlay::Prepare(const Noding& noding) {
  _conflict.reset();
  bool has_z = false;
  for (size_t input = 0; input != 2; ++input) {
    const auto* shape = _shapes[input];
    _is_area[input] = shape && shape->HasAreas();
    _is_line[input] = shape && !shape->HasAreas() && shape->HasLines();
    has_z |= shape && shape->HasZ();
  }
  _lines.Clear(has_z);
  _is_cut = {};
  for (uint8_t input = 0; input != 2; ++input) {
    if (_shapes[input]) {
      AddShape(*_shapes[input], input);
    }
  }
  if (!_noder.Split(_lines, noding, _pieces)) {
    return false;
  }
  _has_edges = _is_cut;
  for (const auto& piece : _pieces.Lines()) {
    _has_edges[piece.source.input] = true;
  }
  if (!_graph.Build(_pieces)) {
    return false;
  }
  _views.clear();
  for (const auto& edge : _graph.Edges()) {
    auto& views = _views.emplace_back();
    for (size_t input = 0; input != 2; ++input) {
      const auto& claim = edge.claims[input];
      auto& view = views[input];
      view.is_hole = claim.is_hole;
      if (claim.kind == EdgeClaim::Kind::Line) {
        view.kind = View::Kind::Line;
      } else if (claim.kind == EdgeClaim::Kind::Area) {
        if (claim.area_on_right == 0) {
          view.kind = View::Kind::Collapse;
        } else {
          const bool is_right = claim.area_on_right > 0;
          view = {.kind = View::Kind::Boundary,
                  .is_hole = claim.is_hole,
                  .left = is_right ? Where::Outside : Where::Inside,
                  .right = is_right ? Where::Inside : Where::Outside,
                  .on = Where::Inside};
        }
      }
    }
  }
  return Label();
}

void EdgeOverlay::ClipRings(const PlaneShape& areas, const Box& box,
                            PlaneResult& result) {
  result.Clear(areas.HasZ());
  auto& rings = result.Rings();
  ForEachPolygon(areas.Runs(), [&](std::span<const Run> polygon) {
    uint32_t count = 0;
    for (const auto& run : polygon) {
      const auto clipped = _clipper.Clip(areas, run, box);
      if (clipped.size() < 4) {
        if (run.role == Role::Shell) {
          break;
        }
        continue;
      }
      for (const auto& vertex : clipped) {
        rings.Add(vertex.at, vertex.z);
      }
      rings.Close({.is_ring = true, .is_hole = run.role == Role::Hole});
      ++count;
    }
    if (count != 0) {
      result.ClosePolygon(count);
    }
    return true;
  });
}

bool EdgeOverlay::Split(const PlaneShape& areas, const PlaneShape& blade,
                        const Noding& noding, PlaneResult& result) {
  _shapes = {&areas, &blade};
  _clip.reset();
  if (!Prepare(noding)) {
    return false;
  }
  _in_area.resize(_graph.HalfCount());
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    _in_area[half] =
      RightOf(half, 0) == Where::Inside || LeftOf(half, 0) == Where::Inside;
  }
  DropOpenLines(_graph, _in_area);
  if (!_rings.BuildFaces(_graph, _in_area)) {
    return false;
  }
  std::vector<uint8_t> is_inside(_rings.Rings().Lines().size(), 0);
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (_in_area[half] != 0 && RightOf(half, 0) == Where::Inside) {
      is_inside[_rings.RingOf(half)] = 1;
    }
  }
  result.Clear(_lines.HasZ());
  for (const auto& polygon : _rings.Polygons()) {
    if (is_inside[polygon.shell] == 0) {
      continue;
    }
    _rings.AddRing(polygon.shell, result);
    for (const auto hole : _rings.HolesOf(polygon)) {
      _rings.AddRing(hole, result);
    }
    result.ClosePolygon(polygon.holes + 1);
  }
  return true;
}

bool EdgeOverlay::Compute(OverlayKind kind, const PlaneShape& left,
                          const PlaneShape* right, const Noding& noding,
                          bool strict, PlaneResult& result) {
  _shapes = {&left, right};
  FindClip(kind, noding);
  if (!Prepare(noding)) {
    return false;
  }
  MarkAreas(kind);
  if (!_rings.Build(_graph, _in_area)) {
    return false;
  }
  result.Clear(_lines.HasZ());
  _rings.AddTo(result);
  const bool has_areas = !_rings.Polygons().empty();
  _flags.assign(_views.size(), 0);
  if (!has_areas || !strict || kind == OverlayKind::SymmetricDifference ||
      kind == OverlayKind::Union) {
    AddLines(kind, strict, has_areas, result);
  }
  if (kind == OverlayKind::Intersection && (!strict || result.IsEmpty())) {
    AddPoints(result);
  }
  return noding.kind == Noding::Kind::Grid || IsAreaPlausible(kind, result);
}

void ShapeLayers::Clear() {
  for (auto& layer : _layers) {
    layer.Clear();
  }
  _dimension = 0;
  _is_collection = false;
}

void ShapeLayers::Begin(duckdb::GeometryShape shape, uint32_t parts) {
  using enum duckdb::GeometryType;
  if (shape.type == GEOMETRYCOLLECTION) {
    _is_collection = true;
    return;
  }
  const auto dimension = [&] -> uint8_t {
    switch (shape.type) {
      case POLYGON:
      case MULTIPOLYGON:
        return 2;
      case LINESTRING:
      case MULTILINESTRING:
        return 1;
      default:
        return 0;
    }
  }();
  _dimension = std::max(_dimension, dimension);
  _target = &_layers[dimension];
  _target->Begin(shape, parts);
}

void ShapeLayers::Read(size_t shapes, Parallel parallel,
                       absl::FunctionRef<void(ShapeLayers&, size_t)> read) {
  constexpr size_t kShapesPerPart = 4096;
  if (shapes <= kShapesPerPart) {
    for (size_t at = 0; at != shapes; ++at) {
      read(*this, at);
    }
    return;
  }
  std::vector<ShapeLayers> parts((shapes - 1) / kShapesPerPart + 1);
  ForEachRange(parallel, shapes, kShapesPerPart, [&](size_t begin, size_t end) {
    auto& part = parts[begin / kShapesPerPart];
    for (auto at = begin; at != end; ++at) {
      read(part, at);
    }
  });
  std::vector<const PlaneShape*> layers(parts.size());
  for (size_t layer = 0; layer != _layers.size(); ++layer) {
    absl::c_transform(parts, layers.begin(), [&](const ShapeLayers& part) {
      return &part._layers[layer];
    });
    _layers[layer].Append(layers, parallel);
  }
  for (const auto& part : parts) {
    _dimension = std::max(_dimension, part._dimension);
    _is_collection |= part._is_collection;
  }
}

void ShapeLayers::PrepareToReuse() const {
  constexpr uint32_t kFewVertices = 64;
  const auto& highest = Highest();
  if (highest.VertexCount() > kFewVertices && !highest.HasTree()) {
    highest.PrepareToShare();
  }
}

bool ShapeLayers::IsEmpty() const noexcept {
  return absl::c_all_of(
    _layers, [](const PlaneShape& layer) { return layer.IsEmpty(); });
}

bool ShapeLayers::HasZ() const noexcept {
  return absl::c_any_of(_layers,
                        [](const PlaneShape& layer) { return layer.HasZ(); });
}

void ShapeLayers::CheckCoordinates(const char* function) const {
  for (const auto& layer : _layers) {
    layer.CheckCoordinates(function);
  }
}

void Overlay::ThrowCrossing(std::optional<Point> near,
                            std::span<const PlaneShape* const> shapes) const {
  Validity validity;
  for (const auto* shape : shapes) {
    if (const auto flaw = near ? std::nullopt : validity.Check(*shape)) {
      near = flaw->at;
    }
  }
  SDB_ENSURE(near, kNotNoded);
  ThrowCrossesItself(_function, _window ? _window->DegreesAt(*near) : *near);
}

void Overlay::ComputeEdges(OverlayKind kind, const PlaneShape& left,
                           const PlaneShape* right, double grid_size,
                           PlaneResult& result) {
  const auto snap = [&](const PlaneShape& shape, const Noding& noding,
                        PlaneShape& snapped) {
    if (!_edges.Compute(OverlayKind::Union, shape, nullptr, noding,
                        /*strict=*/true, _snapped_parts)) {
      return false;
    }
    snapped.Clear();
    _snapped_parts.Write(snapped, PartOrder::AreasLinesPoints);
    return true;
  };
  auto bounds = left.Bounds();
  if (right) {
    bounds.Add(right->Bounds());
  }
  std::optional<Point> conflict;
  const bool done = TryNodings(grid_size, bounds, [&](const Noding& noding) {
    if (_edges.Compute(kind, left, right, noding, /*strict=*/false, result)) {
      return true;
    }
    if (!conflict) {
      conflict = _edges.Conflict();
    }
    return noding.kind == Noding::Kind::Snapped &&
           snap(left, noding, _snapped[0]) &&
           (!right || snap(*right, noding, _snapped[1])) &&
           _edges.Compute(kind, _snapped[0], right ? &_snapped[1] : nullptr,
                          noding, /*strict=*/false, result);
  });
  if (!done) {
    ThrowCrossing(conflict, std::array{&left, right ? right : &left});
  }
}

void Overlay::CollectPoints(const PlaneShape& shape, double grid_size,
                            std::vector<PointAt>& points) {
  points.clear();
  points.reserve(shape.VertexCount());
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    const auto point = shape.At(at);
    points.push_back(
      {grid_size > 0 ? Grid{grid_size}.Round(point) : point, shape.ZAt(at)});
  }
  absl::c_stable_sort(points, [](const PointAt& left, const PointAt& right) {
    return left.at < right.at;
  });
  points.erase(std::unique(points.begin(), points.end(),
                           [](const PointAt& left, const PointAt& right) {
                             return left.at == right.at;
                           }),
               points.end());
}

void Overlay::ComputePoints(OverlayKind kind, const PlaneShape& left,
                            const PlaneShape& right, double grid_size,
                            PlaneResult& result) {
  auto& [own, other] = _points;
  CollectPoints(left, grid_size, own);
  CollectPoints(right, grid_size, other);
  const auto add = [&](const std::vector<PointAt>& from,
                       const std::vector<PointAt>& known, bool wanted) {
    auto at = known.begin();
    for (const auto& point : from) {
      while (at != known.end() && at->at < point.at) {
        ++at;
      }
      if ((at != known.end() && at->at == point.at) == wanted) {
        result.Points().Add(point.at, point.z);
      }
    }
  };
  switch (kind) {
    case OverlayKind::Intersection:
      add(own, other, true);
      break;
    case OverlayKind::Union:
      for (const auto& point : own) {
        result.Points().Add(point.at, point.z);
      }
      add(other, own, false);
      break;
    case OverlayKind::Difference:
      add(own, other, false);
      break;
    case OverlayKind::SymmetricDifference:
      add(own, other, false);
      add(other, own, false);
      break;
  }
}

void Overlay::ComputeMixed(OverlayKind kind, const PlaneShape& points,
                           const PlaneShape& other, bool points_are_left,
                           double grid_size, PlaneResult& result) {
  const bool keeps_other =
    kind == OverlayKind::Union || kind == OverlayKind::SymmetricDifference ||
    (kind == OverlayKind::Difference && !points_are_left);
  const auto* place = &other;
  if (keeps_other) {
    ComputeEdges(OverlayKind::Union, other, nullptr, grid_size, result);
    if (points.HasZ()) {
      result.AddZ();
    }
    if (kind == OverlayKind::Difference) {
      return;
    }
    _place.Clear();
    result.Write(_place, PartOrder::AreasLinesPoints);
    place = &_place;
  }
  CollectPoints(points, grid_size, _points[0]);
  const bool wanted = kind == OverlayKind::Intersection;
  for (const auto& point : _points[0]) {
    if (Covers(*place, point.at) == wanted) {
      result.Points().Add(point.at, point.z);
    }
  }
}

void Overlay::ComputePair(OverlayKind kind, const PlaneShape& left,
                          const PlaneShape& right, double grid_size,
                          PlaneResult& result) {
  result.Clear(left.HasZ() || right.HasZ());
  if (kind == OverlayKind::Intersection &&
      (left.IsEmpty() || right.IsEmpty() ||
       !left.Bounds().Meets(right.Bounds()))) {
    return;
  }
  const bool has_points = left.HasPoints() || right.HasPoints();
  if (left.HasPoints() && right.HasPoints()) {
    ComputePoints(kind, left, right, grid_size, result);
  } else if (has_points) {
    const bool points_are_left = left.HasPoints();
    ComputeMixed(kind, points_are_left ? left : right,
                 points_are_left ? right : left, points_are_left, grid_size,
                 result);
  } else {
    ComputeEdges(kind, left, &right, grid_size, result);
  }
  FillHeights(std::array{&left, &right}, result);
}

void Overlay::UniteAreas(const PlaneShape& areas, double grid_size,
                         PlaneResult& result, Parallel parallel) {
  if (!_dissolver.Unite(areas, grid_size, result, parallel)) {
    ThrowCrossing(_dissolver.Conflict(), std::array{&areas});
  }
}

void Overlay::SplitAreas(const PlaneShape& areas, const PlaneShape& blade,
                         PlaneResult& result) {
  auto bounds = areas.Bounds();
  bounds.Add(blade.Bounds());
  const bool done = TryNodings(0, bounds, [&](const Noding& noding) {
    return _edges.Split(areas, blade, noding, result);
  });
  if (!done) {
    ThrowCrossing(_edges.Conflict(), std::array{&areas});
  }
}

void Overlay::UniteLayers(const ShapeLayers& shapes, double grid_size,
                          bool splits_areas, PlaneResult& result,
                          Parallel parallel) {
  _areas.Clear();
  _lines.Clear();
  if (!shapes.Areas().IsEmpty()) {
    UniteAreas(shapes.Areas(), grid_size, result, parallel);
    if (shapes.Lines().IsEmpty() && shapes.Points().IsEmpty()) {
      if (shapes.HasZ()) {
        result.AddZ();
      }
      return;
    }
    result.Write(_areas, PartOrder::AreasLinesPoints);
  }
  if (!shapes.Lines().IsEmpty()) {
    ComputeEdges(OverlayKind::Union, shapes.Lines(), nullptr, grid_size,
                 result);
    result.Write(_lines, PartOrder::AreasLinesPoints);
  }
  if (_areas.IsEmpty() || _lines.IsEmpty() ||
      !_areas.Bounds().Meets(_lines.Bounds())) {
    result.Clear(shapes.HasZ());
    result.Add(_areas, _areas.Runs());
    result.Add(_lines, _lines.Runs());
  } else if (splits_areas) {
    ComputeEdges(OverlayKind::Union, _lines, &_areas, grid_size, result);
  } else {
    ComputeEdges(OverlayKind::Difference, _lines, &_areas, grid_size, result);
    result.Add(_areas, _areas.Runs());
  }
  if (shapes.HasZ()) {
    result.AddZ();
  }
  CollectPoints(shapes.Points(), grid_size, _points[0]);
  for (const auto& point : _points[0]) {
    if (!Covers(_areas, point.at) && !Covers(_lines, point.at)) {
      result.Points().Add(point.at, point.z);
    }
  }
}

duckdb::string_t Overlay::Finish(const PlaneResult& result, uint8_t dimension,
                                 PartOrder order, ShapeWriter& writer) {
  if (result.IsEmpty()) {
    using enum duckdb::GeometryType;
    writer.Empty({
      dimension == 2 ? POLYGON : (dimension == 1 ? LINESTRING : POINT),
      result.HasZ() ? duckdb::VertexType::XYZ : duckdb::VertexType::XY,
    });
  } else {
    writer.Expect(result.MostBytes());
    result.Write(writer, order);
  }
  return writer.Finish();
}

duckdb::string_t Overlay::Unite(const ShapeLayers& shapes, double grid_size,
                                ShapeWriter& writer, Parallel parallel) {
  shapes.CheckCoordinates(_function);
  UniteLayers(shapes, grid_size, /*splits_areas=*/true, _result, parallel);
  const auto& [points, lines, areas] = shapes.All();
  FillHeights(std::array<const PlaneShape*, 3>{&points, &lines, &areas},
              _result);
  const bool apart = !areas.Bounds().Meets(lines.Bounds());
  return Finish(
    _result, shapes.Dimension(),
    apart ? PartOrder::PointsLinesAreas : PartOrder::PointsAreasLines, writer);
}

void Overlay::Subtract(const ShapeLayers& from, const ShapeLayers& what,
                       double grid_size) {
  for (size_t dimension = 0; dimension != from.All().size(); ++dimension) {
    const auto* rest = &from.All()[dimension];
    for (auto at = dimension; at != what.All().size(); ++at) {
      const auto& other = what.All()[at];
      if (!rest->IsEmpty() && !other.IsEmpty()) {
        ComputePair(OverlayKind::Difference, *rest, other, grid_size, _result);
        _rest.Clear();
        _result.Write(_rest, PartOrder::AreasLinesPoints);
        rest = &_rest.All()[dimension];
      }
    }
    _result.Clear(rest->HasZ());
    _result.Add(*rest, rest->Runs());
    _result.Write(_parts, PartOrder::AreasLinesPoints);
  }
}

void Overlay::ComputeLayers(OverlayKind kind, ShapeLayers& left,
                            ShapeLayers& right, double grid_size) {
  _parts.Clear();
  if (kind == OverlayKind::Union) {
    for (const auto* shapes : {&left, &right}) {
      for (const auto& layer : shapes->All()) {
        _result.Clear(layer.HasZ());
        _result.Add(layer, layer.Runs());
        _result.Write(_parts, PartOrder::AreasLinesPoints);
      }
    }
  } else {
    for (auto* shapes : {&left, &right}) {
      if (shapes->IsCollection() && !shapes->Areas().IsEmpty()) {
        UniteAreas(shapes->Areas(), grid_size, _result);
        shapes->Areas().Clear();
        _result.Write(shapes->Areas(), PartOrder::AreasLinesPoints);
      }
    }
  }
  if (kind == OverlayKind::Intersection) {
    for (const auto& own : left.All()) {
      for (const auto& other : right.All()) {
        ComputePair(kind, own, other, grid_size, _result);
        _result.Write(_parts, PartOrder::AreasLinesPoints);
      }
    }
  } else if (kind != OverlayKind::Union) {
    Subtract(left, right, grid_size);
    if (kind == OverlayKind::SymmetricDifference) {
      Subtract(right, left, grid_size);
    }
  }
  UniteLayers(_parts, grid_size, /*splits_areas=*/false, _result);
  std::array<const PlaneShape*, 6> known;
  for (size_t at = 0; at != 3; ++at) {
    known[at] = &left.All()[at];
    known[at + 3] = &right.All()[at];
  }
  FillHeights(known, _result);
}

duckdb::string_t Overlay::Compute(OverlayKind kind, const OverlaySide& left,
                                  const OverlaySide& right, double grid_size,
                                  ShapeWriter& writer) {
  if (left.shapes.IsEmpty() || right.shapes.IsEmpty()) {
    const bool takes_right = [&] {
      switch (kind) {
        case OverlayKind::Intersection:
          return right.shapes.IsEmpty();
        case OverlayKind::Union:
          return left.shapes.IsEmpty();
        case OverlayKind::Difference:
          return false;
        case OverlayKind::SymmetricDifference:
          return !right.shapes.IsEmpty();
      }
    }();
    (takes_right ? right : left).row.Read(writer);
    return writer.Finish();
  }
  const auto [result, dimension, order] =
    ComputeSides(kind, left.shapes, right.shapes, grid_size);
  return Finish(result, dimension, order, writer);
}

Overlay::Outcome Overlay::ComputeSides(OverlayKind kind, ShapeLayers& left,
                                       ShapeLayers& right, double grid_size) {
  const bool is_symmetric =
    kind == OverlayKind::Union || kind == OverlayKind::SymmetricDifference;
  left.CheckCoordinates(_function);
  right.CheckCoordinates(_function);
  const auto& own = left.Highest();
  const auto& other = right.Highest();
  auto order = PartOrder::AreasLinesPoints;
  if (left.IsCollection() || right.IsCollection()) {
    ComputeLayers(kind, left, right, grid_size);
    order = PartOrder::PointsLinesAreas;
  } else if (is_symmetric && grid_size < 0 &&
             !own.Bounds().Meets(other.Bounds())) {
    _result.Clear(own.HasZ() || other.HasZ());
    _result.Add(own, own.Runs());
    _result.Add(other, other.Runs());
    if (own.HasZ() != other.HasZ()) {
      FillHeights(std::array{&own, &other}, _result);
    }
    if (left.Dimension() < right.Dimension()) {
      order = PartOrder::PointsLinesAreas;
    }
  } else {
    ComputePair(kind, own, other, grid_size, _result);
  }
  const auto dimension = [&] {
    switch (kind) {
      case OverlayKind::Intersection:
        return std::min(left.Dimension(), right.Dimension());
      case OverlayKind::Difference:
        return left.Dimension();
      case OverlayKind::Union:
      case OverlayKind::SymmetricDifference:
        return std::max(left.Dimension(), right.Dimension());
    }
  }();
  return {_result, dimension, order};
}

}  // namespace irs::geo
