////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
/// Copyright 2016 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/offset_curves.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <numbers>
#include <optional>

#include "iresearch/utils/debug/assert.hpp"

namespace irs::geo {
namespace {

constexpr double kLeastGap = 1e-4;
constexpr int32_t kMostSegments = 15000;
constexpr int32_t kManySegments = 8;
constexpr int32_t kLongClosing = 80;
constexpr double kFullTurn = 2 * std::numbers::pi;
constexpr double kQuarterTurn = std::numbers::pi / 2;

double Gap(const Point& left, const Point& right) noexcept {
  return std::sqrt(SquaredGap(left, right));
}

double Snapped(double value) noexcept {
  constexpr double kNothing = 5e-16;
  return std::abs(value) < kNothing ? 0 : value;
}

double AngleOf(const Point& from, const Point& to) noexcept {
  return std::atan2(to.y - from.y, to.x - from.x);
}

double NormalAngle(double angle) noexcept {
  while (angle > std::numbers::pi) {
    angle -= kFullTurn;
  }
  while (angle <= -std::numbers::pi) {
    angle += kFullTurn;
  }
  return angle;
}

Point Moved(const Point& from, double distance, double angle) noexcept {
  return {from.x + distance * Snapped(std::cos(angle)),
          from.y + distance * Snapped(std::sin(angle))};
}

std::optional<Point> CrossingWithEdge(const Point& from, const Point& to,
                                      const Point& start,
                                      const Point& end) noexcept {
  const auto start_side = Side(from, to, start);
  if (start_side == 0) {
    return start;
  }
  const auto end_side = Side(from, to, end);
  if (end_side == 0) {
    return end;
  }
  if (start_side * end_side > 0) {
    return std::nullopt;
  }
  return LinesCrossing(from, to, start, end);
}

}  // namespace

OffsetCurves::OffsetCurves(const BufferStyle& style, double distance,
                           bool is_exact) noexcept
  : _style{style},
    _distance{std::abs(distance)},
    _quantum{kQuarterTurn /
             std::clamp(style.quadrant_segments, 1, kMostSegments)},
    _closing_factor{style.join == LineJoin::Round &&
                        style.quadrant_segments >= kManySegments
                      ? kLongClosing
                      : 1},
    _is_exact{is_exact} {}

bool OffsetCurves::Drop(std::span<const Point> line, double tolerance,
                        bool is_ring) {
  constexpr size_t kSamples = 10;
  constexpr double kMostTurn = 0.0025;
  constexpr double kTiny = 0.05;
  const auto count = line.size();
  const auto concave = tolerance < 0 ? -1 : 1;
  tolerance = std::abs(tolerance);
  _dropped.assign(count, 0);
  const auto next = [&](size_t at) {
    ++at;
    while (at < count && _dropped[at] != 0) {
      ++at;
    }
    return at;
  };
  const auto is_shallow = [&](size_t from, size_t at, size_t to) {
    if (Side(line[from], line[at], line[to]) != concave) {
      return false;
    }
    const auto length = Gap(line[from], line[to]);
    const bool may_turn =
      _style.join == LineJoin::Round || length < kTiny * _distance;
    const auto most =
      may_turn ? tolerance : std::min(tolerance, kMostTurn * length);
    if (!(GapToEdge(line[at], line[from], line[to]) < most)) {
      return false;
    }
    const auto step = std::max<size_t>((to - from) / kSamples, 1);
    for (auto sample = from; sample < to; sample += step) {
      if (!(GapToEdge(line[sample], line[from], line[at]) < most)) {
        return false;
      }
    }
    return true;
  };
  const auto end = is_ring ? count : count - 1;
  bool has_dropped = false;
  bool changed = true;
  while (changed) {
    changed = false;
    size_t from = is_ring ? 0 : 1;
    auto middle = next(from);
    auto last = next(middle);
    while (last < end) {
      const bool drops = is_shallow(from, middle, last);
      if (drops) {
        _dropped[middle] = 1;
        changed = true;
        has_dropped = true;
      }
      from = drops ? last : middle;
      middle = next(from);
      last = next(middle);
    }
  }
  return has_dropped;
}

double OffsetCurves::ToleranceFor(std::span<const Point> line,
                                  double when_crowded) const noexcept {
  constexpr double kNearlyExact = 1e-6;
  constexpr double kCrowd = 64;
  double length = 0;
  for (size_t at = 1; at < line.size(); ++at) {
    length += Gap(line[at - 1], line[at]);
  }
  const bool is_crowded = _distance * line.size() > kCrowd * length;
  return _distance * (is_crowded ? when_crowded : kNearlyExact);
}

void OffsetCurves::Keep(std::span<const Point> line,
                        std::vector<uint32_t>& kept) {
  constexpr double kWhenCrowded = 1e-3;
  Drop(line, -ToleranceFor(line, kWhenCrowded), /*is_ring=*/false);
  kept.clear();
  for (uint32_t at = 0; at != line.size(); ++at) {
    if (_dropped[at] == 0) {
      kept.push_back(at);
    }
  }
}

std::span<const Point> OffsetCurves::Simplified(std::span<const Point> line,
                                                bool on_left, bool is_ring) {
  constexpr double kWhenCrowded = 1e-2;
  if (_is_exact) {
    return line;
  }
  const auto tolerance = ToleranceFor(line, kWhenCrowded);
  if (!Drop(line, on_left ? tolerance : -tolerance, is_ring)) {
    return line;
  }
  _simplified.clear();
  for (size_t at = 0; at != line.size(); ++at) {
    if (_dropped[at] == 0) {
      _simplified.push_back(line[at]);
    }
  }
  return _simplified;
}

OffsetCurves::Edge OffsetCurves::Moved(const Point& from, const Point& to,
                                       bool on_left) const noexcept {
  constexpr double kLeastSquare = 0x1p-900;
  constexpr double kEnlarged = 0x1p600;
  auto dx = to.x - from.x;
  auto dy = to.y - from.y;
  if (dx * dx + dy * dy < kLeastSquare) {
    dx *= kEnlarged;
    dy *= kEnlarged;
  }
  const auto length = std::sqrt(dx * dx + dy * dy);
  const auto signed_distance = on_left ? _distance : -_distance;
  const auto ux = signed_distance * dx / length;
  const auto uy = signed_distance * dy / length;
  return {{from.x - uy, from.y + ux}, {to.x - uy, to.y + ux}};
}

void OffsetCurves::Add(const Point& point) {
  if (_curve.empty() || !(Gap(point, _curve.back()) < _distance * kLeastGap)) {
    _curve.push_back(point);
  }
}

void OffsetCurves::CloseRing() {
  if (!_curve.empty() && _curve.front() != _curve.back()) {
    _curve.push_back(_curve.front());
  }
}

void OffsetCurves::Start(const Point& from, const Point& to, bool on_left) {
  _corner = from;
  _after = to;
  _on_left = on_left;
  _outgoing = Moved(from, to, on_left);
}

void OffsetCurves::Next(const Point& point, bool adds_start) {
  _before = _corner;
  _corner = _after;
  _after = point;
  SDB_ASSERT(_corner != _after);
  _incoming = Moved(_before, _corner, _on_left);
  _outgoing = Moved(_corner, _after, _on_left);
  const auto side = Side(_before, _corner, _after);
  if (side == 0) {
    TurnBack(adds_start);
  } else if ((side < 0) == _on_left) {
    TurnOutside(side, adds_start);
  } else {
    TurnInside();
  }
}

void OffsetCurves::TurnBack(bool adds_start) {
  const auto meeting = MeetingOf(_before, _corner, _corner, _after);
  if (meeting.count < 2) {
    return;
  }
  if (_style.join == LineJoin::Round) {
    AddFillet(_corner, _incoming.to, _outgoing.from, /*clockwise=*/_on_left);
    return;
  }
  if (adds_start) {
    Add(_incoming.to);
  }
  Add(_outgoing.from);
}

void OffsetCurves::TurnOutside(int side, bool adds_start) {
  constexpr double kNearlyStraight = 1e-3;
  if (Gap(_incoming.to, _outgoing.from) < _distance * kNearlyStraight) {
    Add(Gap(_before, _corner) > Gap(_corner, _after) ? _incoming.to
                                                     : _outgoing.from);
    return;
  }
  switch (_style.join) {
    case LineJoin::Mitre:
      JoinMitre();
      break;
    case LineJoin::Bevel:
      JoinBevel();
      break;
    case LineJoin::Round:
      if (adds_start) {
        Add(_incoming.to);
      }
      AddFillet(_corner, _incoming.to, _outgoing.from,
                /*clockwise=*/side < 0);
      Add(_outgoing.from);
      break;
  }
}

bool OffsetCurves::IsNearFlatEnd(const Point& corner,
                                 double reach) const noexcept {
  constexpr double kAroundEnd = 1.1;
  const auto near = reach + kAroundEnd * _distance;
  return _has_flat_ends && absl::c_any_of(_ends, [&](const Point& end) {
           return SquaredGap(corner, end) <= near * near;
         });
}

void OffsetCurves::TurnInside() {
  if (_is_exact) {
    Add(_incoming.to);
    Add(_corner);
    Add(_outgoing.from);
    return;
  }
  const auto meeting =
    MeetingOf(_incoming.from, _incoming.to, _outgoing.from, _outgoing.to);
  const bool meets = meeting.count != 0;
  _misses_parts |=
    IsNearFlatEnd(_corner, meets ? Gap(_corner, meeting.points[0]) : _distance);
  if (meets) {
    Add(meeting.points[0]);
    return;
  }
  const auto toward_corner = [&](const Point& at) {
    const auto factor = static_cast<double>(_closing_factor);
    return Point{(factor * at.x + _corner.x) / (factor + 1),
                 (factor * at.y + _corner.y) / (factor + 1)};
  };
  Add(_incoming.to);
  Add(toward_corner(_incoming.to));
  Add(toward_corner(_outgoing.from));
  Add(_outgoing.from);
}

void OffsetCurves::JoinBevel() {
  Add(_incoming.to);
  Add(_outgoing.from);
}

void OffsetCurves::JoinMitre() {
  const auto limit = _style.mitre_limit * _distance;
  const auto tip =
    LinesCrossing(_incoming.from, _incoming.to, _outgoing.from, _outgoing.to);
  if (std::abs(tip.x) <= kLargestCoordinate &&
      std::abs(tip.y) <= kLargestCoordinate && Gap(tip, _corner) <= limit) {
    Add(tip);
  } else if (GapToEdge(_corner, _incoming.to, _outgoing.from) >= limit) {
    JoinBevel();
  } else {
    JoinLimitedMitre(limit);
  }
}

void OffsetCurves::JoinLimitedMitre(double limit) {
  const auto back = AngleOf(_corner, _before);
  auto between = AngleOf(_corner, _after) - back;
  if (between <= -std::numbers::pi) {
    between += kFullTurn;
  } else if (between > std::numbers::pi) {
    between -= kFullTurn;
  }
  const auto bisector = NormalAngle(back + between / 2);
  const auto middle = geo::Moved(_corner, -limit, bisector);
  const auto across = NormalAngle(bisector + kQuarterTurn);
  const auto start = geo::Moved(middle, _distance, across);
  const auto end = geo::Moved(middle, _distance, across + std::numbers::pi);
  const auto first = CrossingWithEdge(_incoming.from, _incoming.to, start, end);
  const auto second =
    CrossingWithEdge(_outgoing.from, _outgoing.to, start, end);
  if (first && second) {
    Add(*first);
    Add(*second);
  } else {
    JoinBevel();
  }
}

void OffsetCurves::AddFillet(const Point& corner, const Point& from,
                             const Point& to, bool clockwise) {
  auto start = AngleOf(corner, from);
  const auto end = AngleOf(corner, to);
  if (clockwise) {
    if (start <= end) {
      start += kFullTurn;
    }
  } else if (start >= end) {
    start -= kFullTurn;
  }
  Add(from);
  AddArc(corner, start, end, clockwise);
  Add(to);
}

void OffsetCurves::AddArc(const Point& center, double from, double to,
                          bool clockwise) {
  const auto total = std::abs(from - to);
  const auto count = static_cast<int32_t>(total / _quantum + 0.5);
  if (count < 1) {
    return;
  }
  const auto step = clockwise ? -(total / count) : total / count;
  for (int32_t at = 0; at != count; ++at) {
    Add(geo::Moved(center, _distance, from + at * step));
  }
}

void OffsetCurves::AddEndCap(const Point& from, const Point& to) {
  const auto left = Moved(from, to, /*on_left=*/true);
  const auto right = Moved(from, to, /*on_left=*/false);
  const auto angle = AngleOf(from, to);
  switch (_style.cap) {
    case EndCap::Round:
      Add(left.to);
      AddArc(to, angle + kQuarterTurn, angle - kQuarterTurn,
             /*clockwise=*/true);
      Add(right.to);
      break;
    case EndCap::Flat:
      Add(left.to);
      Add(right.to);
      break;
    case EndCap::Square: {
      const auto dx = _distance * Snapped(std::cos(angle));
      const auto dy = _distance * Snapped(std::sin(angle));
      Add({left.to.x + dx, left.to.y + dy});
      Add({right.to.x + dx, right.to.y + dy});
      break;
    }
  }
}

void OffsetCurves::Follow(std::span<const Point> line) {
  for (size_t at = 2; at < line.size(); ++at) {
    Next(line[at], /*adds_start=*/true);
  }
  Add(_outgoing.to);
}

void OffsetCurves::FollowBack(std::span<const Point> line) {
  for (auto at = line.size() - 2; at-- != 0;) {
    Next(line[at], /*adds_start=*/true);
  }
  Add(_outgoing.to);
}

void OffsetCurves::AroundPoint(const Point& center) {
  switch (_style.cap) {
    case EndCap::Round:
      Add({center.x + _distance, center.y});
      AddArc(center, 0, kFullTurn, /*clockwise=*/true);
      break;
    case EndCap::Square:
      Add({center.x + _distance, center.y + _distance});
      Add({center.x + _distance, center.y - _distance});
      Add({center.x - _distance, center.y - _distance});
      Add({center.x - _distance, center.y + _distance});
      break;
    case EndCap::Flat:
      return;
  }
  CloseRing();
}

void OffsetCurves::AroundLine(std::span<const Point> line) {
  _ends = {line.front(), line.back()};
  _has_flat_ends = _style.cap == EndCap::Flat;
  const auto there = Simplified(line, /*on_left=*/true, /*is_ring=*/false);
  Start(there[0], there[1], /*on_left=*/true);
  Follow(there);
  AddEndCap(there[there.size() - 2], there.back());
  const auto back = Simplified(line, /*on_left=*/false, /*is_ring=*/false);
  Start(back.back(), back[back.size() - 2], /*on_left=*/true);
  FollowBack(back);
  AddEndCap(back[1], back[0]);
  CloseRing();
}

void OffsetCurves::AlongLine(std::span<const Point> line, bool on_right) {
  const auto path = Simplified(line, !on_right, /*is_ring=*/false);
  if (on_right) {
    Start(path.back(), path[path.size() - 2], /*on_left=*/true);
    Add(_outgoing.from);
    FollowBack(path);
  } else {
    Start(path[0], path[1], /*on_left=*/true);
    Add(_outgoing.from);
    Follow(path);
  }
}

void OffsetCurves::BesideRing(std::span<const Point> ring, bool on_left,
                              bool is_exact) {
  const auto path =
    Simplified(ring, on_left,
               /*is_ring=*/ring.size() > 3 && ring.front() == ring.back());
  _is_exact = is_exact;
  const auto last = path.size() - 1;
  Start(path[last - 1], path[0], on_left);
  for (size_t at = 1; at <= last; ++at) {
    Next(path[at], /*adds_start=*/at != 1);
  }
  CloseRing();
}

}  // namespace irs::geo
