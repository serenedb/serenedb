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

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/offset_curves.hpp"

namespace irs::geo {

class OffsetLine {
 public:
  void Compute(std::span<const Point> line, double distance,
               const BufferStyle& style, LineSet& result);

 private:
  struct Section {
    std::vector<Point> points;
    double place;
  };

  void AddSections(std::span<const Point> ring, std::span<const Point> curve,
                   double most_gap);

  OffsetCurves _curves;
  Buffer _buffer;
  PlaneResult _area;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
  std::vector<double> _xs;
  std::vector<double> _ys;
  std::vector<double> _places;
  std::vector<Section> _sections;
};

}  // namespace irs::geo
