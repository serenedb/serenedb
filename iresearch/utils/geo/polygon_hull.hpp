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

#pragma once

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/corner_queue.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class PolygonHull {
 public:
  void Compute(const PlaneShape& areas, double fraction, bool is_outer,
               PlaneResult& result);

 private:
  struct Range {
    bool Has(uint32_t vertex) const noexcept {
      return vertex >= first && vertex < end;
    }

    uint32_t first;
    uint32_t end;
  };

  Triangle TriangleAt(uint32_t vertex) const noexcept;
  void Offer(uint32_t vertex);
  bool HoldsVertex(const Corner& corner, const Range& others);
  void ReduceRing(const Run& run, double fraction, const Range& others);

  const PlaneShape* _areas = nullptr;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
  CornerQueue _corners;
};

}  // namespace irs::geo
