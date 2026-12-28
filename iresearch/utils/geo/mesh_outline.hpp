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
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/triangulation.hpp"

namespace irs::geo {

class MeshOutline {
 public:
  void Compute(const Triangulation& mesh, const Sites& sites,
               std::span<const uint8_t> is_in, bool has_z, PlaneResult& result);

 private:
  static constexpr uint32_t kNone = Triangulation::kNone;

  void AddLine(const Triangulation& mesh, const Sites& sites, uint32_t half);

  std::vector<uint32_t> _borders;
  std::vector<uint32_t> _border_from;
  std::vector<uint8_t> _is_shared;
  LineSet _pieces;
  LineGraph _graph;
  RingBuilder _rings;
  std::vector<uint8_t> _in_area;
};

}  // namespace irs::geo
