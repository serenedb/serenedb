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

#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

enum class EndCap : uint8_t {
  Round,
  Flat,
  Square,
};

enum class LineJoin : uint8_t {
  Round,
  Mitre,
  Bevel,
};

enum class BufferSide : uint8_t {
  Both,
  Left,
  Right,
};

struct BufferStyle {
  bool operator==(const BufferStyle&) const = default;

  int32_t quadrant_segments = 8;
  EndCap cap = EndCap::Round;
  LineJoin join = LineJoin::Round;
  BufferSide side = BufferSide::Both;
  double mitre_limit = 5;
};

class OffsetCurves {
 public:
  void Reset(const BufferStyle& style, double distance,
             bool is_exact = false) noexcept;

  void AroundPoint(const Point& center);
  void AroundLine(std::span<const Point> line);
  void AlongLine(std::span<const Point> line, bool on_right);
  void BesideRing(std::span<const Point> ring, bool on_left, bool is_exact);

  std::span<const Point> Curve() const noexcept { return _curve; }
  bool MissesPartsAtEnds() const noexcept { return _misses_parts; }

  void Keep(std::span<const Point> line, std::vector<uint32_t>& kept);

 private:
  struct Edge {
    Point from;
    Point to;
  };

  bool Drop(std::span<const Point> line, double tolerance, bool is_ring);
  double ToleranceFor(std::span<const Point> line,
                      double when_crowded) const noexcept;
  std::span<const Point> Simplified(std::span<const Point> line, bool on_left,
                                    bool is_ring);

  Edge Moved(const Point& from, const Point& to, bool on_left) const noexcept;

  void Add(const Point& point);
  void CloseRing();
  void Start(const Point& from, const Point& to, bool on_left);
  void Next(const Point& point, bool adds_start);
  void Follow(std::span<const Point> line);
  void FollowBack(std::span<const Point> line);

  void TurnBack(bool adds_start);
  void TurnOutside(int side, bool adds_start);
  void TurnInside();
  bool IsNearFlatEnd(const Point& corner, double reach) const noexcept;
  void JoinMitre();
  void JoinLimitedMitre(double limit);
  void JoinBevel();
  void AddFillet(const Point& corner, const Point& from, const Point& to,
                 bool clockwise);
  void AddArc(const Point& center, double from, double to, bool clockwise);
  void AddEndCap(const Point& from, const Point& to);

  BufferStyle _style;
  double _distance = 0;
  double _quantum = 0;
  std::vector<Point> _curve;
  std::vector<Point> _simplified;
  std::vector<uint8_t> _dropped;
  Point _before{};
  Point _corner{};
  Point _after{};
  Edge _incoming{};
  Edge _outgoing{};
  std::array<Point, 2> _ends{};
  int32_t _closing_factor = 1;
  bool _on_left = true;
  bool _is_exact = false;
  bool _has_flat_ends = false;
  bool _misses_parts = false;
};

}  // namespace irs::geo
