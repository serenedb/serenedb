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
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"

namespace irs::geo {

class Outline {
 public:
  void Clear() { _borders.clear(); }

  void AddWithAreaOnLeft(uint32_t from, uint32_t to) {
    _borders.push_back({from, to});
  }
  bool IsEmpty() const noexcept { return _borders.empty(); }

  bool Build(std::span<const Point> points, std::span<const double> zs,
             bool has_z, PlaneResult& result);

 private:
  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  struct Border {
    uint32_t from;
    uint32_t to;
  };

  void AddLine(std::span<const Point> points, std::span<const double> zs,
               uint32_t border);

  std::vector<Border> _borders;
  std::vector<uint32_t> _border_from;
  std::vector<uint8_t> _is_shared;
  LineSet _pieces;
  LineGraph _graph;
  RingBuilder _rings;
  std::vector<uint8_t> _in_area;
};

}  // namespace irs::geo
