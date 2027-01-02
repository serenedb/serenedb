////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions, and others
/// Copyright 2019-2020 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/noder.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

double ZBetween(const Point& at, const Point& from, double from_z,
                const Point& to, double to_z) noexcept {
  if (std::isnan(from_z) || std::isnan(to_z)) {
    return std::isnan(from_z) ? to_z : from_z;
  }
  if (at == from || from_z == to_z) {
    return from_z;
  }
  if (at == to) {
    return to_z;
  }
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  const auto x = at.x - from.x;
  const auto y = at.y - from.y;
  return from_z +
         (to_z - from_z) * std::sqrt((x * x + y * y) / (dx * dx + dy * dy));
}

double Middle(double left, double right) noexcept {
  if (std::isnan(left) || std::isnan(right)) {
    return std::isnan(left) ? right : left;
  }
  return (left + right) / 2;
}

Point OrderedCrossing(Point from, Point to, Point other_from,
                      Point other_to) noexcept {
  if (to < from) {
    std::swap(from, to);
  }
  if (other_to < other_from) {
    std::swap(other_from, other_to);
  }
  return other_from < from || (other_from == from && other_to < to)
           ? CrossingOf(other_from, other_to, from, to)
           : CrossingOf(from, to, other_from, other_to);
}

Point StepsBack(const LineSet& pieces, uint32_t first, uint32_t last) noexcept {
  const auto along = [&](const double* values) {
    const bool rises = values[first] <= values[last];
    auto farthest = values[first];
    double most = 0;
    for (auto at = first + 1; at <= last; ++at) {
      const auto step = rises ? values[at] - farthest : farthest - values[at];
      if (step > 0) {
        farthest = values[at];
      } else {
        most = std::max(most, -step);
      }
    }
    return most;
  };
  return {along(pieces.Xs()), along(pieces.Ys())};
}

}  // namespace

double Noder::ZAt(uint32_t vertex) const noexcept {
  return _lines->HasZ() ? _zs[vertex]
                        : std::numeric_limits<double>::quiet_NaN();
}

double Noder::ZOn(uint32_t edge, const Point& at) const noexcept {
  return _lines->HasZ() ? ZBetween(at, At(edge), _lines->ZAt(edge),
                                   At(edge + 1), _lines->ZAt(edge + 1))
                        : std::numeric_limits<double>::quiet_NaN();
}

void Noder::Start(const LineSet& lines) {
  _lines = &lines;
  _marks.assign(lines.VertexCount(), 0);
  _stops.clear();
  _has_rounded = false;
  if (lines.HasZ()) {
    _zs.assign(lines.Zs(), lines.Zs() + lines.VertexCount());
  }
}

void Noder::Index() {
  const auto& lines = *_lines;
  _pairs.Fill(lines.Xs(), lines.Ys(), lines.VertexCount());
  _tree.Clear();
  for (uint32_t at = 0; at != lines.Lines().size(); ++at) {
    const auto& line = lines.Lines()[at];
    _tree.Add(at, line.first, line.size, /*connected=*/true, lines.Xs(),
              lines.Ys());
  }
  _tree.Finish();
}

bool Noder::IsEnd(uint32_t vertex, uint32_t line) const noexcept {
  const auto& own = _lines->Lines()[line];
  return vertex == own.first || vertex == own.Last();
}

bool Noder::AreAdjacent(const EdgeAt& left,
                        const EdgeAt& right) const noexcept {
  if (left.run != right.run) {
    return false;
  }
  const auto [first, second] = std::minmax(left.edge, right.edge);
  if (second == first + 1) {
    return true;
  }
  const auto& line = _lines->Lines()[left.run];
  return first == line.first && second + 1 == line.Last() &&
         At(line.first) == At(line.Last());
}

bool Noder::HaveSameNeighbours(uint32_t vertex, uint32_t other) const noexcept {
  const auto before = At(vertex - 1);
  const auto after = At(vertex + 1);
  const auto other_before = At(other - 1);
  const auto other_after = At(other + 1);
  return (before == other_before && after == other_after) ||
         (before == other_after && after == other_before);
}

void Noder::MarkNode(uint32_t vertex, double z) {
  _marks[vertex] |= kNode;
  if (_lines->HasZ() && std::isnan(_zs[vertex])) {
    _zs[vertex] = z;
  }
}

void Noder::AddStop(uint32_t edge, const Point& at, double z, bool rounded) {
  const auto from = At(edge);
  const auto to = At(edge + 1);
  if (at == from) {
    MarkNode(edge, z);
  } else if (at == to) {
    MarkNode(edge + 1, z);
  } else {
    const auto dx = to.x - from.x;
    const auto dy = to.y - from.y;
    const bool wide = std::abs(dx) >= std::abs(dy);
    const auto own = wide ? at.x : at.y;
    _marks[edge] |= kStops;
    _stops.push_back({.at = at,
                      .z = z,
                      .along = (wide ? dx : dy) >= 0 ? own : -own,
                      .edge = edge,
                      .rounded = rounded});
    _has_rounded |= rounded;
  }
}

void Noder::Share(const EdgeAt& vertex, const EdgeAt& other) {
  const auto left = vertex.edge;
  const auto right = other.edge;
  if ((_marks[left] & _marks[right] & kNode) != 0) {
    return;
  }
  if (IsEnd(left, vertex.run) || IsEnd(right, other.run) ||
      !HaveSameNeighbours(left, right)) {
    MarkNode(left, _lines->ZAt(right));
    MarkNode(right, _lines->ZAt(left));
  } else {
    _marks[left] |= kShared;
    _marks[right] |= kShared;
  }
}

void Noder::Touch(const EdgeAt& vertex, const EdgeAt& edge) {
  const auto at = At(vertex.edge);
  if (at == At(edge.edge)) {
    Share(vertex, edge);
  } else if (at == At(edge.edge + 1)) {
    Share(vertex, {edge.edge + 1, edge.run});
  } else {
    auto z = _lines->ZAt(vertex.edge);
    if (std::isnan(z)) {
      z = ZOn(edge.edge, at);
    }
    MarkNode(vertex.edge, z);
    AddStop(edge.edge, at, z, /*rounded=*/false);
  }
}

void Noder::Meet(const EdgeAt& left, const EdgeAt& right) {
  if (AreAdjacent(left, right)) {
    return;
  }
  const auto from = At(left.edge);
  const auto to = At(left.edge + 1);
  const auto other_from = At(right.edge);
  const auto other_to = At(right.edge + 1);
  const auto side_from = Side(from, to, other_from);
  const auto side_to = Side(from, to, other_to);
  if (side_from * side_to > 0) {
    return;
  }
  const auto other_side_from = Side(other_from, other_to, from);
  const auto other_side_to = Side(other_from, other_to, to);
  if (other_side_from * other_side_to > 0) {
    return;
  }
  if (side_from * side_to != 0 && other_side_from * other_side_to != 0) {
    const auto at = OrderedCrossing(from, to, other_from, other_to);
    const auto z = Middle(ZOn(left.edge, at), ZOn(right.edge, at));
    AddStop(left.edge, at, z, /*rounded=*/true);
    AddStop(right.edge, at, z, /*rounded=*/true);
    return;
  }
  const auto box = Box::Of(from, to);
  const auto other_box = Box::Of(other_from, other_to);
  if (side_from == 0 && box.Covers(other_from)) {
    Touch(right, left);
  }
  if (side_to == 0 && box.Covers(other_to)) {
    Touch({right.edge + 1, right.run}, left);
  }
  if (other_side_from == 0 && other_box.Covers(from)) {
    Touch(left, right);
  }
  if (other_side_to == 0 && other_box.Covers(to)) {
    Touch({left.edge + 1, left.run}, right);
  }
}

void Noder::MarkSpikes() {
  const auto mark = [&](uint32_t before, uint32_t vertex, uint32_t after,
                        uint32_t edge_before, uint32_t edge_after) {
    const auto a = At(before);
    const auto b = At(vertex);
    const auto c = At(after);
    const auto dx = a.x - b.x;
    const auto dy = a.y - b.y;
    const auto other_dx = c.x - b.x;
    const auto other_dy = c.y - b.y;
    const auto left = dx * other_dy;
    const auto right = dy * other_dx;
    if (dx * other_dx + dy * other_dy <= 0 ||
        std::abs(left - right) >
          4 * kSideError * (std::abs(left) + std::abs(right)) ||
        Side(a, b, c) != 0) [[likely]] {
      return;
    }
    MarkNode(vertex, ZAt(vertex));
    if (Box::Of(b, c).Covers(a)) {
      MarkNode(before, ZOn(edge_after, a));
      AddStop(edge_after, a, _lines->ZAt(before), /*rounded=*/false);
    }
    if (Box::Of(a, b).Covers(c)) {
      MarkNode(after, ZOn(edge_before, c));
      AddStop(edge_before, c, _lines->ZAt(after), /*rounded=*/false);
    }
  };
  for (const auto& line : _lines->Lines()) {
    const auto last = line.Last();
    for (auto at = line.first + 1; at < last; ++at) {
      mark(at - 1, at, at + 1, at - 1, at);
    }
    if (At(line.first) == At(last)) {
      mark(last - 1, last, line.first + 1, last - 1, line.first);
    }
  }
}

void Noder::MarkReturns() {
  for (const auto& line : _lines->Lines()) {
    for (auto at = line.first + 1; at < line.Last(); ++at) {
      if (At(at - 1) == At(at + 1)) {
        _marks[at] |= kNode;
      }
    }
  }
}

void Noder::Emit(LineSet& pieces, bool whole) {
  const auto& lines = *_lines;
  const auto across = [&](const Stop& stop) {
    const auto from = At(stop.edge);
    const auto to = At(stop.edge + 1);
    const auto dx = to.x - from.x;
    const auto dy = to.y - from.y;
    const bool wide = std::abs(dx) >= std::abs(dy);
    const auto own = wide ? stop.at.y : stop.at.x;
    return (wide ? dy : dx) >= 0 ? own : -own;
  };
  ordering::UnstableSort(
    std::span{_stops}, [&](const Stop& left, const Stop& right) {
      if (left.edge != right.edge) {
        return left.edge < right.edge;
      }
      return left.along != right.along ? left.along < right.along
                                       : across(left) < across(right);
    });
  pieces.Clear(lines.HasZ());
  pieces.Reserve(size_t{lines.VertexCount()} + 2 * _stops.size());
  _split.clear();
  if (_has_rounded) {
    _placed.resize(lines.VertexCount());
  }
  const auto* zs = lines.HasZ() ? _zs.data() : nullptr;
  auto stop = _stops.begin();
  for (const auto& line : lines.Lines()) {
    const auto last = line.Last();
    uint32_t shared = 0;
    const auto close = [&] {
      pieces.Close(line.source, shared);
      shared = 0;
    };
    auto vertex = line.first;
    pieces.Add(At(vertex), ZAt(vertex));
    while (vertex != last) {
      if ((_marks[vertex] & kStops) != 0) {
        SplitEdge split{.edge = vertex,
                        .first = pieces.VertexCount() - 1,
                        .last = 0,
                        .rounded = false};
        for (; stop != _stops.end() && stop->edge == vertex; ++stop) {
          split.rounded |= stop->rounded;
          if (pieces.At(pieces.VertexCount() - 1) == stop->at) {
            continue;
          }
          pieces.Add(stop->at, stop->z);
          if (!whole) {
            close();
            pieces.Add(stop->at, stop->z);
          }
        }
        split.last = pieces.VertexCount();
        _split.push_back(split);
      } else if (_has_rounded) {
        _placed[vertex] = pieces.VertexCount() - 1;
      }
      auto end = vertex + 1;
      while (end != last && _marks[end] == 0) {
        ++end;
      }
      if (_has_rounded) {
        const auto base = pieces.VertexCount();
        for (auto at = vertex + 1; at != end; ++at) {
          _placed[at] = base + (at - vertex - 1);
        }
      }
      pieces.Add(lines.Xs() + vertex + 1, lines.Ys() + vertex + 1,
                 zs ? zs + vertex + 1 : nullptr, end - vertex);
      vertex = end;
      if (vertex == last) {
        break;
      }
      if (!whole && (_marks[vertex] & kNode) != 0) {
        close();
        pieces.Add(At(vertex), ZAt(vertex));
      } else if ((_marks[vertex] & kShared) != 0 && shared == 0) {
        shared = pieces.OpenSize() - 1;
      }
    }
    close();
  }
}

bool Noder::Fit(const LineSet& pieces, uint32_t left, uint32_t right) const {
  const auto from = pieces.At(left);
  const auto to = pieces.At(left + 1);
  const auto other_from = pieces.At(right);
  const auto other_to = pieces.At(right + 1);
  if (from == to || other_from == other_to) {
    return true;
  }
  const auto box = Box::Of(from, to);
  const auto other_box = Box::Of(other_from, other_to);
  if (!box.Meets(other_box)) {
    return true;
  }
  const bool turns = to == other_from || to == other_to;
  const bool other_turns = other_to == from || other_to == to;
  const auto& shared = turns ? to : from;
  if (shared == (other_turns ? other_to : other_from)) {
    const auto& end = turns ? from : to;
    const auto& other_end = other_turns ? other_from : other_to;
    if (_ends[left + turns] != _ends[right + other_turns]) {
      return false;
    }
    if (end == other_end) {
      return _ends[left + !turns] == _ends[right + !other_turns];
    }
    return Side(shared, end, other_end) != 0 ||
           (!Box::Of(shared, end).Covers(other_end) &&
            !Box::Of(shared, other_end).Covers(end));
  }
  const auto side_from = Side(from, to, other_from);
  const auto side_to = Side(from, to, other_to);
  if (side_from * side_to > 0) {
    return true;
  }
  const auto other_side_from = Side(other_from, other_to, from);
  const auto other_side_to = Side(other_from, other_to, to);
  if (other_side_from * other_side_to > 0) {
    return true;
  }
  if (side_from * side_to != 0 && other_side_from * other_side_to != 0) {
    return false;
  }
  const auto fits = [&](uint32_t vertex, const Point& at, uint32_t edge,
                        const Point& start, const Point& end) {
    if (at == start) {
      return _ends[vertex] == _ends[edge];
    }
    return at == end && _ends[vertex] == _ends[edge + 1];
  };
  return (side_from != 0 || !box.Covers(other_from) ||
          fits(right, other_from, left, from, to)) &&
         (side_to != 0 || !box.Covers(other_to) ||
          fits(right + 1, other_to, left, from, to)) &&
         (other_side_from != 0 || !other_box.Covers(from) ||
          fits(left, from, right, other_from, other_to)) &&
         (other_side_to != 0 || !other_box.Covers(to) ||
          fits(left + 1, to, right, other_from, other_to));
}

bool Noder::Fit(const LineSet& pieces, const SplitEdge& left,
                const SplitEdge& right) const {
  const auto box_of = [&](const SplitEdge& split) {
    auto box = Box::Of(pieces.At(split.first), pieces.At(split.last));
    box.low = {box.low.x - split.slack.x, box.low.y - split.slack.y};
    box.high = {box.high.x + split.slack.x, box.high.y + split.slack.y};
    return box;
  };
  if (!box_of(left).Meets(box_of(right))) {
    return true;
  }
  const auto left_size = left.last - left.first;
  const auto right_size = right.last - right.first;
  if (left_size == 1 && right_size == 1) {
    return Fit(pieces, left.first, right.first);
  }
  const auto in_halves = [](const SplitEdge& split, auto&& fits) {
    auto low = split;
    auto high = split;
    low.last = high.first = std::midpoint(split.first, split.last);
    return fits(low) && fits(high);
  };
  if (left_size >= right_size) {
    return in_halves(
      left, [&](const SplitEdge& half) { return Fit(pieces, half, right); });
  }
  return in_halves(
    right, [&](const SplitEdge& half) { return Fit(pieces, left, half); });
}

Noder::SplitEdge Noder::PiecesOf(uint32_t edge) const {
  if ((_marks[edge] & kStops) == 0) {
    const auto at = _placed[edge];
    return {.edge = edge, .first = at, .last = at + 1, .rounded = false};
  }
  return *absl::c_lower_bound(_split, edge,
                              [](const SplitEdge& split, uint32_t wanted) {
                                return split.edge < wanted;
                              });
}

bool Noder::CrossAgain(const LineSet& pieces) {
  for (auto& split : _split) {
    split.slack = StepsBack(pieces, split.first, split.last);
  }
  _ends.assign(pieces.VertexCount(), 0);
  for (const auto& piece : pieces.Lines()) {
    _ends[piece.first] = 1;
    _ends[piece.Last()] = 1;
  }
  bool fit = true;
  for (const auto& split : _split) {
    if (!split.rounded) {
      continue;
    }
    const auto edge = split.edge;
    const auto box = _pairs.BoxOf(edge);
    _tree.ForEachLeaf(
      _open_nodes, [&](const Box& other) { return fit && box.Meets(other); },
      [&](const EdgeTree::Leaf& leaf) {
        for (auto other = leaf.first; other != leaf.first + leaf.edges;
             ++other) {
          if (!fit || other == edge || !box.Meets(_pairs.BoxOf(other))) {
            continue;
          }
          const auto parts = PiecesOf(other);
          fit = (parts.rounded && other < edge) || Fit(pieces, split, parts);
        }
      });
    if (!fit) {
      return true;
    }
  }
  return false;
}

bool Noder::Split(const LineSet& lines, const Noding& noding, LineSet& pieces) {
  switch (noding.kind) {
    case Noding::Kind::Exact:
      SDB_IF_FAILURE("geo_exact_noding") { return false; }
      return SplitExactly(lines, pieces);
    case Noding::Kind::Snapped:
      SDB_IF_FAILURE("geo_snapped_noding") { return false; }
      return SplitSnapped(lines, noding.size, pieces);
    case Noding::Kind::Grid:
      SplitOnGrid(lines, Grid{noding.size}, pieces);
      return true;
  }
  SDB_UNREACHABLE();
}

bool Noder::SplitExactly(const LineSet& lines, LineSet& pieces) {
  Start(lines);
  Index();
  MarkSpikes();
  _pairs.ForEach(_tree, 0, [&](const EdgeAt& left, const EdgeAt& right) {
    Meet(left, right);
    return true;
  });
  Emit(pieces, /*whole=*/false);
  return !_has_rounded || !CrossAgain(pieces);
}

void Noder::MeetNear(const EdgeAt& left, const EdgeAt& right,
                     double tolerance) {
  const auto from = At(left.edge);
  const auto to = At(left.edge + 1);
  const auto other_from = At(right.edge);
  const auto other_to = At(right.edge + 1);
  if (!AreAdjacent(left, right)) {
    const auto meeting = MeetingOf(from, to, other_from, other_to);
    if (meeting.count == 1) {
      const auto at = _snapped.Snap(meeting.points[0]);
      const auto z = Middle(ZOn(left.edge, at), ZOn(right.edge, at));
      AddStop(left.edge, at, z, /*rounded=*/true);
      AddStop(right.edge, at, z, /*rounded=*/true);
    }
  }
  const auto near = tolerance * tolerance;
  const auto touch = [&](uint32_t vertex, uint32_t edge) {
    const auto at = At(vertex);
    const auto start = At(edge);
    const auto end = At(edge + 1);
    if (SquaredGap(at, start) >= near && SquaredGap(at, end) >= near &&
        SquaredGap(at, start, end) < near) {
      const auto z = _lines->ZAt(vertex);
      AddStop(edge, at, std::isnan(z) ? ZOn(edge, at) : z, /*rounded=*/true);
      MarkNode(vertex, z);
    }
  };
  touch(left.edge, right.edge);
  touch(left.edge + 1, right.edge);
  touch(right.edge, left.edge);
  touch(right.edge + 1, left.edge);
}

bool Noder::SplitSnapped(const LineSet& lines, double tolerance,
                         LineSet& pieces) {
  constexpr uint32_t kVerticesPerSeed = 100;
  constexpr double kGoldenRatio = 0.6180339887498949;
  _snapped.Clear(tolerance);
  for (const auto& line : lines.Lines()) {
    auto part = 0.0;
    for (uint32_t seed = 0; seed != line.size / kVerticesPerSeed; ++seed) {
      part += kGoldenRatio;
      part -= std::floor(part);
      _snapped.Snap(
        lines.At(line.first + static_cast<uint32_t>(line.size * part)));
    }
  }
  _moved.Clear(lines.HasZ());
  for (const auto& line : lines.Lines()) {
    for (auto at = line.first; at != line.first + line.size; ++at) {
      _moved.AddUnlessRepeated(_snapped.Snap(lines.At(at)), lines.ZAt(at));
    }
    if (_moved.OpenSize() < 2) {
      _moved.DropOpen();
    } else {
      _moved.Close(line.source);
    }
  }
  constexpr int kMostRounds = 5;
  for (int round = 0; round != kMostRounds; ++round) {
    Start(_moved);
    Index();
    MarkReturns();
    _pairs.ForEach(_tree, 2 * tolerance,
                   [&](const EdgeAt& left, const EdgeAt& right) {
                     MeetNear(left, right, tolerance);
                     return true;
                   });
    Emit(pieces, /*whole=*/false);
    if (!_has_rounded || !CrossAgain(pieces)) {
      return true;
    }
    std::swap(pieces, _moved);
  }
  return false;
}

void Noder::MeetOnGrid(const EdgeAt& left, const EdgeAt& right,
                       double nearness) {
  const auto from = At(left.edge);
  const auto to = At(left.edge + 1);
  const auto other_from = At(right.edge);
  const auto other_to = At(right.edge + 1);
  const auto meeting = MeetingOf(from, to, other_from, other_to);
  bool inside = false;
  for (uint32_t at = 0; at != meeting.count; ++at) {
    const auto& point = meeting.points[at];
    inside |= (point != from && point != to) ||
              (point != other_from && point != other_to);
  }
  if (inside) {
    for (uint32_t at = 0; at != meeting.count; ++at) {
      const auto& point = meeting.points[at];
      const auto z = Middle(ZOn(left.edge, point), ZOn(right.edge, point));
      _crossings.push_back({point, z});
      AddStop(left.edge, point, z, /*rounded=*/true);
      AddStop(right.edge, point, z, /*rounded=*/true);
    }
    return;
  }
  const auto near = nearness * nearness;
  const auto touch = [&](uint32_t vertex, uint32_t edge) {
    const auto at = At(vertex);
    const auto start = At(edge);
    const auto end = At(edge + 1);
    if (SquaredGap(at, start) >= near && SquaredGap(at, end) >= near &&
        SquaredGap(at, start, end) < near) {
      const auto z = _lines->ZAt(vertex);
      _crossings.push_back({at, z});
      AddStop(edge, at, z, /*rounded=*/true);
    }
  };
  touch(left.edge, right.edge);
  touch(left.edge + 1, right.edge);
  touch(right.edge, left.edge);
  touch(right.edge + 1, left.edge);
}

void Noder::SplitOnGrid(const LineSet& lines, const Grid& grid,
                        LineSet& pieces) {
  constexpr double kNearnessFactor = 100;
  const auto nearness = grid.size / kNearnessFactor;
  _crossings.clear();
  Start(lines);
  Index();
  _pairs.ForEach(_tree, nearness, [&](const EdgeAt& left, const EdgeAt& right) {
    MeetOnGrid(left, right, nearness);
    return true;
  });
  _pixels.Clear(grid);
  for (const auto& crossing : _crossings) {
    _pixels.Add(crossing.at, crossing.z, /*is_node=*/true);
  }
  for (uint32_t at = 0; at != lines.VertexCount(); ++at) {
    _pixels.Add(lines.At(at), lines.ZAt(at), /*is_node=*/false);
  }
  _pixels.Finish();

  Emit(_noded, /*whole=*/true);
  _snaps.clear();
  _moved.Clear(lines.HasZ());
  for (const auto& line : _noded.Lines()) {
    const auto first = _noded.At(line.first);
    _moved.Add(grid.Round(first), _noded.ZAt(line.first));
    for (auto at = line.first + 1; at != line.first + line.size; ++at) {
      const auto edge = _moved.VertexCount() - 1;
      const auto rounded = grid.Round(_noded.At(at));
      if (rounded == _moved.At(edge)) {
        continue;
      }
      _pixels.ForEachOn(
        _noded.At(at - 1), _noded.At(at), [&](const Point& pixel, double z) {
          _snaps.push_back(
            {.at = pixel, .z = z, .edge = edge, .rounded = false});
        });
      _moved.Add(rounded, _noded.ZAt(at));
    }
    if (_moved.OpenSize() < 2) {
      _moved.DropOpen();
    } else {
      _moved.Close(line.source);
    }
  }
  Start(_moved);
  for (const auto& snap : _snaps) {
    AddStop(snap.edge, snap.at, snap.z, /*rounded=*/false);
  }
  for (uint32_t at = 0; at != _moved.VertexCount(); ++at) {
    if (_pixels.IsNode(_moved.At(at))) {
      _marks[at] |= kNode;
    }
  }
  MarkReturns();
  Emit(pieces, /*whole=*/false);
}

}  // namespace irs::geo
