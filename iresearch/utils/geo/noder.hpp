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

#include <cmath>
#include <cstdint>
#include <string_view>
#include <vector>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/snapping.hpp"

namespace irs::geo {

struct Noding {
  enum class Kind : uint8_t {
    Exact,
    Snapped,
    Grid,
  };

  Kind kind = Kind::Exact;
  double size = 0;
};

inline constexpr std::string_view kNotNoded =
  "lines still cross each other after they were split where they cross";

inline double SmallestSnapping(const Box& bounds) noexcept {
  constexpr double kSnapsPerMagnitude = 1e12;
  return bounds.Magnitude() / kSnapsPerMagnitude;
}

template<typename Try>
bool TryNodings(double grid_size, const Box& bounds, Try&& try_noding) {
  constexpr uint32_t kSnappings = 5;
  constexpr int kSafeDigits = 14;
  if (grid_size > 0) {
    return try_noding(Noding{.kind = Noding::Kind::Grid, .size = grid_size});
  }
  if (try_noding(Noding{})) {
    return true;
  }
  Noding noding{.kind = Noding::Kind::Snapped,
                .size = SmallestSnapping(bounds)};
  for (uint32_t at = 0; at != kSnappings; ++at, noding.size *= 10) {
    SDB_IF_FAILURE("geo_finest_snapping") {
      if (at == 0) {
        continue;
      }
    }
    if (try_noding(noding)) {
      return true;
    }
  }
  const auto digits = static_cast<int>(std::log10(bounds.Magnitude()) + 1);
  return try_noding(Noding{.kind = Noding::Kind::Grid,
                           .size = std::pow(10.0, digits - kSafeDigits)});
}

class Noder {
 public:
  bool Split(const LineSet& lines, const Noding& noding, LineSet& pieces);

 private:
  enum Mark : uint8_t {
    kShared = 1,
    kNode = 2,
    kStops = 4,
  };

  struct Stop {
    Point at;
    double z;
    double along;
    uint32_t edge;
    bool rounded;
  };

  struct SplitEdge {
    uint32_t edge;
    uint32_t first;
    uint32_t last;
    bool rounded;
    Point slack{};
  };

  Point At(uint32_t vertex) const noexcept { return _lines->At(vertex); }
  double ZAt(uint32_t vertex) const noexcept;
  double ZOn(uint32_t edge, const Point& at) const noexcept;

  bool SplitExactly(const LineSet& lines, LineSet& pieces);
  bool SplitSnapped(const LineSet& lines, double tolerance, LineSet& pieces);
  void SplitOnGrid(const LineSet& lines, const Grid& grid, LineSet& pieces);

  void Start(const LineSet& lines);
  void Index();
  bool AreAdjacent(const EdgeAt& left, const EdgeAt& right) const noexcept;
  bool IsEnd(uint32_t vertex, uint32_t line) const noexcept;
  bool HaveSameNeighbours(uint32_t vertex, uint32_t other) const noexcept;

  void MarkSpikes();
  void MarkReturns();
  void MarkNode(uint32_t vertex, double z);
  void AddStop(uint32_t edge, const Point& at, double z, bool rounded);
  void Meet(const EdgeAt& left, const EdgeAt& right);
  void Touch(const EdgeAt& vertex, const EdgeAt& edge);
  void Share(const EdgeAt& vertex, const EdgeAt& other);
  void MeetNear(const EdgeAt& left, const EdgeAt& right, double tolerance);
  void MeetOnGrid(const EdgeAt& left, const EdgeAt& right, double nearness);

  void Emit(LineSet& pieces, bool whole);
  bool CrossAgain(const LineSet& pieces);
  bool Fit(const LineSet& pieces, uint32_t left, uint32_t right) const;
  bool Fit(const LineSet& pieces, const SplitEdge& left,
           const SplitEdge& right) const;
  SplitEdge PiecesOf(uint32_t edge) const;

  const LineSet* _lines = nullptr;
  EdgeTree _tree;
  EdgePairs _pairs;
  std::vector<EdgeTree::Node> _open_nodes;
  std::vector<uint8_t> _marks;
  std::vector<double> _zs;
  std::vector<Stop> _stops;
  std::vector<uint32_t> _placed;
  std::vector<SplitEdge> _split;
  std::vector<uint8_t> _ends;
  bool _has_rounded = false;

  LineSet _noded;
  LineSet _moved;
  std::vector<Stop> _snaps;
  SnapIndex _snapped;
  HotPixels _pixels;
  std::vector<HotPixels::Place> _crossings;
};

}  // namespace irs::geo
