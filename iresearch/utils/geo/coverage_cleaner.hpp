////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2025 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/circles.hpp"
#include "iresearch/utils/geo/coverage.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/plane_result.hpp"

namespace irs::geo {

enum class OverlapMerge : uint8_t {
  LongestBorder,
  MaxArea,
  MinArea,
  MinIndex,
};

class CoverageCleaner {
 public:
  void Clean(const Coverage& coverage, double max_gap, double snapping,
             OverlapMerge merge);

  void AddRow(uint32_t row, PlaneResult& result);

 private:
  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  struct Border {
    uint32_t face;
    double length;
  };

  struct OwnedHalf {
    uint32_t row;
    uint32_t half;
  };

  struct Overlap {
    uint32_t face;
    uint32_t first_parent;
    uint32_t parents;
  };

  struct Share {
    uint32_t row;
    uint32_t border;
  };

  void Node(double snapping);
  void FindFaces();
  void DrawFace(uint32_t face);
  void FindParents(uint32_t face);
  std::span<const Border> BordersOf(uint32_t face) const noexcept {
    return std::span{_borders}.subspan(
      _first_borders[face], _first_borders[face + 1] - _first_borders[face]);
  }
  double BorderWith(uint32_t face, uint32_t row) const;
  uint32_t PickOwner(uint32_t face, std::span<const uint32_t> parents,
                     OverlapMerge merge) const;
  void Give(uint32_t face, uint32_t row);
  bool IsNarrow(uint32_t face, double max_gap);
  uint32_t PickNeighbor(uint32_t face);
  void CollectBorders();

  const Coverage* _coverage = nullptr;
  LineSet _lines;
  LineSet _pieces;
  Noder _noder;
  LineGraph _graph;
  RingBuilder _faces;
  std::vector<uint8_t> _kept;
  std::vector<uint32_t> _face_of_ring;
  std::vector<Border> _borders;
  std::vector<uint32_t> _first_borders;
  std::vector<Share> _shares;
  std::vector<double> _face_areas;
  std::vector<double> _row_areas;
  std::vector<uint32_t> _owners;
  std::vector<uint32_t> _parents;
  std::vector<AreaLocator> _locators;
  std::vector<OwnedHalf> _owned;
  EdgeTree _rows;
  std::vector<Box> _row_boxes;
  std::vector<EdgeTree::Node> _open;
  Circles _circles;
  PlaneResult _face;
  PlaneShape _face_shape;
  LineGraph _row_graph;
  RingBuilder _row_rings;
  std::vector<uint8_t> _in_area;
};

}  // namespace irs::geo
