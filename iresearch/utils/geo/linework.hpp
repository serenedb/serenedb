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

#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/line_merger.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

void AddLinesOf(const PlaneShape& shape, uint8_t input, LineSet& lines);

class Linework {
 public:
  void Node(const PlaneShape& shape, LineSet& nodes);

  bool Split(const PlaneShape& lines, const PlaneShape& blade, LineSet& parts);

  void Share(const PlaneShape& left, const PlaneShape& right, LineSet& forward,
             LineSet& backward);

 private:
  void Read(const PlaneShape& left, const PlaneShape* right);

  LineSet _lines;
  LineSet _pieces;
  LineSet _shared;
  Noder _noder;
  LineGraph _graph;
  LineMerger _merger;
};

}  // namespace irs::geo
