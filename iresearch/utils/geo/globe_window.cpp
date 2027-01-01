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

#include "iresearch/utils/geo/globe_window.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2shapeutil_contains_brute_force.h>

#include <algorithm>
#include <cmath>
#include <numbers>
#include <optional>

#include "iresearch/utils/containers/find.hpp"

namespace irs::geo {
namespace {

constexpr double kPi = std::numbers::pi;
constexpr double kFar = 100;
constexpr double kHuge = 1e4;
constexpr int kCorners = 8;
constexpr double kCorner = 2 * kPi / kCorners;

double BearingOf(const Point& across) noexcept {
  return std::atan2(across.y, across.x);
}

double TurnBetween(const Point& from, const Point& to) noexcept {
  return std::atan2(from.x * to.y - from.y * to.x,
                    from.x * to.x + from.y * to.y);
}

Point OnOctagon(double size, double bearing) noexcept {
  const auto within = bearing - std::floor(bearing / kCorner) * kCorner;
  const auto radius =
    size * std::cos(kCorner / 2) / std::cos(within - kCorner / 2);
  return {radius * std::cos(bearing), radius * std::sin(bearing)};
}

class Arc {
 public:
  Arc(const S2Point& from, const S2Point& to, const GlobeFrame& frame) noexcept
    : _from{from} {
    const auto along = from.DotProd(to);
    const auto ahead = to - along * from;
    const auto size = ahead.Norm();
    _length = std::atan2(size, along);
    _ahead = size > 0 ? ahead / size : ahead;
    const auto start = frame.Up(from);
    const auto slope = frame.Up(_ahead);
    _highest = std::atan2(slope, start);
    _height = std::hypot(start, slope);
  }

  std::optional<double> Rising(double height) const noexcept {
    return Within(_highest - Aside(height), height);
  }
  std::optional<double> Falling(double height) const noexcept {
    return Within(_highest + Aside(height), height);
  }

  double PartOf(double angle) const noexcept {
    return _length > 0 ? angle / _length : 0;
  }

  S2Point At(double angle) const noexcept {
    return std::cos(angle) * _from + std::sin(angle) * _ahead;
  }

 private:
  double Aside(double height) const noexcept {
    return std::acos(std::min(height / _height, 1.0));
  }

  std::optional<double> Within(double angle, double height) const noexcept {
    return _height > height && angle >= 0 && angle <= _length
             ? std::optional{angle}
             : std::nullopt;
  }

  S2Point _from;
  S2Point _ahead;
  double _length;
  double _highest;
  double _height;
};

}  // namespace

GlobeCap GlobeCap::Around(const GlobeShape& shape) {
  S2Point sum{0, 0, 0};
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    sum += shape.At(at);
  }
  constexpr double kApart = 1e-9;
  auto center = sum.Norm() > kApart ? sum.Normalize() : shape.At(0);
  struct Farthest {
    uint32_t vertex;
    double cosine;
  };
  const auto farthest = [&](const S2Point& from) {
    Farthest found{0, 2};
    for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
      if (const auto cosine = shape.At(at).DotProd(from);
          cosine < found.cosine) {
        found = {at, cosine};
      }
    }
    return found;
  };
  auto best = farthest(center);
  constexpr double kWide = 0.5;
  if (best.cosine < kWide) {
    constexpr int kRounds = 64;
    auto from = center;
    auto far = best;
    for (int round = 2; round != kRounds; ++round) {
      const auto moved = from + (shape.At(far.vertex) - from) / round;
      if (moved.Norm() < kApart) {
        break;
      }
      from = moved.Normalize();
      far = farthest(from);
      if (far.cosine > best.cosine) {
        best = far;
        center = from;
      }
    }
  }
  return {center, std::acos(std::clamp(best.cosine, -1.0, 1.0))};
}

bool GlobeWindow::MixesDimensions(std::span<const Run> runs) noexcept {
  const auto is_ring = [](const Run& run) { return run.IsRing(); };
  const auto is_same = [&](const Run& run) {
    return run.role == runs[0].role || (is_ring(run) && is_ring(runs[0]));
  };
  return !absl::c_all_of(runs, is_same);
}

bool GlobeWindow::Sees(const S2Point& point) const noexcept {
  static const double kLeast = std::cos(kReach);
  return _frame.Up(point) >= kLeast;
}

Point GlobeWindow::DegreesAt(const Point& place) const {
  if (const auto* known = FindIn(_known, place)) {
    return *known;
  }
  return DegreesOf(_frame.Back(1, place).Normalize());
}

void GlobeWindow::Add(const Point& at, double height) {
  _xs.push_back(at.x);
  _ys.push_back(at.y);
  _zs.push_back(height);
}

void GlobeWindow::Close(uint32_t first) {
  _parts.push_back({first, static_cast<uint32_t>(_xs.size()) - first});
}

void GlobeWindow::DrawPart(const GlobeShape& shape, std::span<const Run> runs) {
  _parts.clear();
  _xs.clear();
  _ys.clear();
  _zs.clear();
  _role = runs[0].role;
  switch (_role) {
    case Role::Point:
      return DrawPoints(shape, runs[0]);
    case Role::Line:
      return DrawLine(shape, runs[0]);
    default:
      return DrawPolygon(shape, runs);
  }
}

void GlobeWindow::DrawPoints(const GlobeShape& shape, const Run& run) {
  for (auto at = run.first; at != run.first + run.size; ++at) {
    if (Sees(shape.At(at))) {
      const auto place = _frame.PlaceOf(shape.At(at));
      _known.try_emplace(place, shape.DegreesAt(at));
      Add(place, shape.HeightAt(at));
    }
  }
  if (!_xs.empty()) {
    Close(0);
  }
}

void GlobeWindow::Walk(const GlobeShape& shape, const Run& run) {
  static const double kLeast = std::cos(kReach);
  _steps.clear();
  const auto add_inside = [&](const S2Point& point, double height) {
    _steps.push_back({_frame.PlaceOf(point), height, 0, true});
  };
  const auto add_outside = [&](const S2Point& from, const S2Point& to) {
    const auto turned = TurnBetween(_frame.Across(from), _frame.Across(to));
    if (!_steps.empty() && !_steps.back().is_inside) {
      _steps.back().turned += turned;
    } else {
      _steps.push_back({{}, 0, turned, false});
    }
  };
  for (auto at = run.first; at != run.first + run.size; ++at) {
    const auto& point = shape.At(at);
    const bool is_seen = Sees(point);
    if (is_seen) {
      add_inside(point, shape.HeightAt(at));
      _known.try_emplace(_steps.back().at, shape.DegreesAt(at));
    }
    if (at + 1 == run.first + run.size) {
      break;
    }
    const auto& next = shape.At(at + 1);
    const bool sees_next = Sees(next);
    if (is_seen && sees_next) {
      continue;
    }
    const Arc arc{point, next, _frame};
    const auto height_at = [&](double angle) {
      const auto from = shape.HeightAt(at);
      return from + (shape.HeightAt(at + 1) - from) * arc.PartOf(angle);
    };
    const auto rising = is_seen ? std::nullopt : arc.Rising(kLeast);
    const auto falling = sees_next ? std::nullopt : arc.Falling(kLeast);
    const bool crosses =
      (is_seen || rising) && (sees_next || falling) && (rising || falling);
    if (!crosses) {
      add_outside(point, next);
      continue;
    }
    if (rising) {
      const auto enters = arc.At(*rising);
      add_outside(point, enters);
      add_inside(enters, height_at(*rising));
    }
    if (falling) {
      const auto leaves = arc.At(*falling);
      add_inside(leaves, height_at(*falling));
      add_outside(leaves, next);
    }
  }
}

void GlobeWindow::DrawLine(const GlobeShape& shape, const Run& run) {
  Walk(shape, run);
  constexpr uint32_t kLeastVertices = 2;
  auto first = static_cast<uint32_t>(_xs.size());
  const auto close = [&] {
    if (_xs.size() - first >= kLeastVertices) {
      Close(first);
    }
    first = static_cast<uint32_t>(_xs.size());
  };
  for (const auto& step : _steps) {
    if (step.is_inside) {
      Add(step.at, step.height);
    } else {
      close();
    }
  }
  close();
}

void GlobeWindow::AddFrame(double size) {
  const auto first = static_cast<uint32_t>(_xs.size());
  for (int corner = 0; corner <= kCorners; ++corner) {
    Add(OnOctagon(size, corner % kCorners * kCorner), 0);
  }
  Close(first);
}

GlobeWindow::Ring GlobeWindow::DrawRing(double huge) {
  const auto start =
    absl::c_find_if(_steps, [](const Step& step) { return step.is_inside; });
  if (start == _steps.end()) {
    double turned = 0;
    for (const auto& step : _steps) {
      turned += step.turned;
    }
    if (std::abs(turned) < kPi) {
      return Ring::Unseen;
    }
    AddFrame(huge);
    return turned > 0 ? Ring::HoldsInside : Ring::HoldsOutside;
  }
  std::rotate(_steps.begin(), start, _steps.end());
  const auto first = static_cast<uint32_t>(_xs.size());
  for (size_t at = 0; at != _steps.size();) {
    if (_steps[at].is_inside) {
      Add(_steps[at].at, _steps[at].height);
      ++at;
      continue;
    }
    double turned = 0;
    for (; at != _steps.size() && !_steps[at].is_inside; ++at) {
      turned += _steps[at].turned;
    }
    constexpr double kLeastTurn = 1e-9;
    if (std::abs(turned) < kLeastTurn) {
      continue;
    }
    const Point left{_xs.back(), _ys.back()};
    const auto from = BearingOf(left);
    const auto to = from + turned;
    const auto size = kFar * (1 + std::abs(turned));
    const auto height = _zs.back();
    Add(OnOctagon(size, from), height);
    if (turned > 0) {
      for (auto corner = std::floor(from / kCorner) + 1; corner * kCorner < to;
           ++corner) {
        Add(OnOctagon(size, corner * kCorner), height);
      }
    } else {
      for (auto corner = std::ceil(from / kCorner) - 1; corner * kCorner > to;
           --corner) {
        Add(OnOctagon(size, corner * kCorner), height);
      }
    }
    Add(OnOctagon(size, to), height);
  }
  if (const Point begin{_xs[first], _ys[first]};
      begin != Point{_xs.back(), _ys.back()}) {
    Add(begin, _zs[first]);
  }
  double area = 0;
  double length = 0;
  for (size_t at = first + 1; at < _xs.size(); ++at) {
    area += (_xs[at - 1] - _xs[first]) * (_ys[at] - _ys[first]) -
            (_xs[at] - _xs[first]) * (_ys[at - 1] - _ys[first]);
    length += std::hypot(_xs[at] - _xs[at - 1], _ys[at] - _ys[at - 1]);
  }
  constexpr double kRounding = 1e-15;
  if (std::abs(area) <= kRounding * length) {
    _xs.resize(first);
    _ys.resize(first);
    _zs.resize(first);
    return Ring::Flat;
  }
  Close(first);
  return area > 0 ? Ring::HoldsInside : Ring::HoldsOutside;
}

void GlobeWindow::DrawPolygon(const GlobeShape& shape,
                              std::span<const Run> rings) {
  Walk(shape, rings[0]);
  const auto shell = DrawRing(2 * kHuge);
  if (shell == Ring::Flat) {
    return;
  }
  std::optional<size_t> outer;
  for (const auto& hole : rings.subspan(1)) {
    Walk(shape, hole);
    if (DrawRing(kHuge) == Ring::HoldsInside) {
      outer = _parts.size() - 1;
    }
  }
  if (shell == Ring::HoldsInside) {
    return;
  }
  if (outer) {
    std::swap(_parts[0], _parts[*outer]);
    return;
  }
  const bool is_around =
    shell == Ring::HoldsOutside || !_parts.empty() ||
    absl::c_any_of(shape.Layers(), [&](const GlobeShape::Layer& layer) {
      return layer.dimension() == 2 &&
             shape.At(layer.VertexOf(0)) == shape.At(rings[0].first) &&
             s2shapeutil::ContainsBruteForce(layer, _frame.Back(1, {0, 0}));
    });
  if (is_around) {
    AddFrame(4 * kHuge);
    std::rotate(_parts.begin(), _parts.end() - 1, _parts.end());
  }
}

}  // namespace irs::geo
