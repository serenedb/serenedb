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

#include "iresearch/utils/geo/dissolve.hpp"
#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/validity.hpp"

namespace irs::geo {

class Polygonizer {
 public:
  void Read(const LineSet& lines);

  void AddFaces(PlaneResult& result);

  void AddArea(PlaneResult& result);

 private:
  bool IsValid(uint32_t ring);
  void AddFace(const RingBuilder::Polygon& polygon, PlaneResult& result);

  Noder _noder;
  LineSet _pieces;
  LineGraph _graph;
  RingBuilder _faces;
  Dissolver _dissolver;
  Validity _validity;
  std::vector<uint8_t> _kept;
  bool _is_noded = true;
};

}  // namespace irs::geo
