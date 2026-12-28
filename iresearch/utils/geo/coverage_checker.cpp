////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2022 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/coverage_checker.hpp"

#include <algorithm>
#include <cmath>
#include <optional>
#include <utility>

namespace irs::geo {
namespace {

struct Segment {
  static double PartOf(const Segment& on, const Point& point) noexcept {
    const auto dx = on.to.x - on.from.x;
    const auto dy = on.to.y - on.from.y;
    return ((point.x - on.from.x) * dx + (point.y - on.from.y) * dy) /
           (dx * dx + dy * dy);
  }

  std::optional<Segment> Projected(const Segment& onto) const noexcept {
    const auto first = PartOf(onto, from);
    const auto last = PartOf(onto, to);
    if ((first >= 1 && last >= 1) || (first <= 0 && last <= 0)) {
      return std::nullopt;
    }
    const auto at = [&](double part) {
      return part <= 0 ? onto.from
             : part >= 1
               ? onto.to
               : Point{onto.from.x + part * (onto.to.x - onto.from.x),
                       onto.from.y + part * (onto.to.y - onto.from.y)};
    };
    return Segment{at(first), at(last)};
  }

  Point from;
  Point to;
};

}  // namespace

void CoverageChecker::MatchSides() {
  const auto sides = _coverage->Sides();
  for (size_t at = 0; at != sides.size();) {
    auto end = at;
    uint32_t forward = 0;
    while (end != sides.size() && sides[end].Key() == sides[at].Key()) {
      forward += sides[end++].IsForward();
    }
    const auto backward = static_cast<uint32_t>(end - at) - forward;
    for (; at != end; ++at) {
      const bool is_forward = sides[at].IsForward();
      auto& flags = _flags[sides[at].vertex];
      if ((is_forward ? forward : backward) > 1) {
        flags |= kInvalid;
      }
      if ((is_forward ? backward : forward) > 0) {
        flags |= kMatched;
      }
    }
  }
}

bool CoverageChecker::GoesInside(uint32_t node, const Point& toward) const {
  const auto& shape = _coverage->Shape();
  const auto runs = shape.Runs();
  const auto element = runs[_coverage->RunAt(node)].element;
  const auto at = shape.At(node);
  for (const auto vertex : _coverage->VerticesAt(_coverage->IdOf(node))) {
    const auto run = _coverage->RunAt(vertex);
    const auto& ring = runs[run];
    const auto closing = ring.first + ring.size - 1;
    if (ring.element != element || vertex == closing) {
      continue;
    }
    auto from = shape.At((vertex == ring.first ? closing : vertex) - 1);
    auto to = shape.At(vertex + 1);
    if (toward == from || toward == to) {
      return false;
    }
    if (!_coverage->IsAreaOnRight(run)) {
      std::swap(from, to);
    }
    if (!IsOnRight(at, from, to, toward)) {
      return false;
    }
  }
  return true;
}

bool CoverageChecker::RunsAlong(uint32_t vertex,
                                uint32_t other) const noexcept {
  const auto& shape = _coverage->Shape();
  const Segment own{shape.At(vertex), shape.At(vertex + 1)};
  const Segment near{shape.At(other), shape.At(other + 1)};
  const auto on_near = own.Projected(near);
  auto on_own = near.Projected(own);
  if (!on_near || !on_own) {
    return false;
  }
  const auto squared = _gap * _gap;
  if (SquaredGap(on_near->from, on_near->to) <= squared ||
      SquaredGap(on_own->from, on_own->to) <= squared) {
    return false;
  }
  if (SquaredGap(on_near->from, on_own->to) <
      SquaredGap(on_near->from, on_own->from)) {
    std::swap(on_own->from, on_own->to);
  }
  return SquaredGap(on_near->from, on_own->from) <= squared &&
         SquaredGap(on_near->to, on_own->to) <= squared;
}

bool CoverageChecker::Interferes(uint32_t vertex, uint32_t other) const {
  const auto& shape = _coverage->Shape();
  const auto from = shape.At(vertex);
  const auto to = shape.At(vertex + 1);
  const auto other_from = shape.At(other);
  const auto other_to = shape.At(other + 1);
  if ((from == other_from && to == other_to) ||
      (from == other_to && to == other_from)) {
    return false;
  }
  const auto meeting = MeetingOf(from, to, other_from, other_to);
  if (meeting.count == 2 || meeting.proper) {
    return true;
  }
  if (meeting.count == 1) {
    const auto& at = meeting.points[0];
    const bool at_both_ends =
      (at == from || at == to) && (at == other_from || at == other_to);
    if (!at_both_ends || GoesInside(at == other_from ? other : other + 1,
                                    at == from ? to : from)) {
      return true;
    }
  }
  return _gap > 0 && RunsAlong(vertex, other);
}

void CoverageChecker::CompareWithNear(uint32_t row, const Run& run,
                                      uint32_t vertex) {
  const auto& shape = _coverage->Shape();
  auto box = Box::Of(shape.At(vertex), shape.At(vertex + 1));
  box = {{box.low.x - _gap, box.low.y - _gap},
         {box.high.x + _gap, box.high.y + _gap}};
  bool found = false;
  shape.Tree().ForEachLeaf(
    _open, [&](const Box& other) { return !found && box.Meets(other); },
    [&](const EdgeTree::Leaf& leaf) {
      if (_coverage->RowOf(leaf.run) == row) {
        return;
      }
      for (auto other = leaf.first; !found && other != leaf.first + leaf.edges;
           ++other) {
        found = box.Meets(Box::Of(shape.At(other), shape.At(other + 1))) &&
                Interferes(vertex, other);
      }
    });
  if (found) {
    _flags[vertex] |= kInvalid;
  }
}

void CoverageChecker::FindInside(uint32_t row) {
  const auto& shape = _coverage->Shape();
  for (const auto& run : _coverage->RunsOf(row)) {
    const auto last = run.first + run.size - 2;
    for (auto vertex = run.first; vertex <= last; ++vertex) {
      if (_flags[vertex] != 0 ||
          !shape.LocateInAreas(shape.At(vertex), run.polygonal).inside) {
        continue;
      }
      _flags[vertex] |= kInvalid;
      const auto before = vertex == run.first ? last : vertex - 1;
      if (_flags[before] == 0) {
        _flags[before] |= kInvalid;
      }
    }
  }
}

void CoverageChecker::Check(const Coverage& coverage, double gap) {
  _coverage = &coverage;
  _gap = std::max(gap, 0.0);
  _flags.assign(coverage.Shape().VertexCount(), 0);
  MatchSides();
  for (uint32_t row = 0; row != coverage.Rows(); ++row) {
    for (const auto& run : coverage.RunsOf(row)) {
      for (auto vertex = run.first; vertex + 1 != run.first + run.size;
           ++vertex) {
        if (_flags[vertex] == 0) {
          CompareWithNear(row, run, vertex);
        }
      }
    }
    FindInside(row);
  }
}

void CoverageChecker::AddInvalid(uint32_t row, LineSet& lines) const {
  const auto& shape = _coverage->Shape();
  const auto add = [&](uint32_t vertex) {
    lines.Add(shape.At(vertex), shape.ZAt(vertex));
  };
  for (const auto& run : _coverage->RunsOf(row)) {
    const auto count = run.size - 1;
    const auto is_invalid = [&](uint32_t at) {
      return IsInvalid(run.first + at % count);
    };
    uint32_t valid = 0;
    while (valid != count && is_invalid(valid)) {
      ++valid;
    }
    if (valid == count) {
      for (uint32_t at = 0; at <= count; ++at) {
        add(run.first + at);
      }
      lines.Close({});
      continue;
    }
    for (uint32_t step = 1; step <= count; ++step) {
      const auto at = valid + step;
      if (is_invalid(at)) {
        if (!is_invalid(at - 1)) {
          add(run.first + at % count);
        }
        add(run.first + (at + 1) % count);
        if (!is_invalid(at + 1)) {
          lines.Close({});
        }
      }
    }
  }
}

}  // namespace irs::geo
