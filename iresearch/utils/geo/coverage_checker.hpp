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
#include <vector>

#include "iresearch/utils/geo/coverage.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

class CoverageChecker {
 public:
  void Check(const Coverage& coverage, double gap);

  void AddInvalid(uint32_t row, LineSet& lines) const;

 private:
  static constexpr uint8_t kMatched = 1;
  static constexpr uint8_t kInvalid = 2;

  bool IsInvalid(uint32_t vertex) const noexcept {
    return (_flags[vertex] & kInvalid) != 0;
  }

  void MatchSides();
  void CompareWithNear(uint32_t row, const Run& run, uint32_t vertex);
  bool Interferes(uint32_t vertex, uint32_t other) const;
  bool GoesInside(uint32_t node, const Point& toward) const;
  bool RunsAlong(uint32_t vertex, uint32_t other) const noexcept;
  void FindInside(uint32_t row);

  const Coverage* _coverage = nullptr;
  double _gap = 0;
  std::vector<uint8_t> _flags;
  std::vector<EdgeTree::Node> _open;
};

}  // namespace irs::geo
