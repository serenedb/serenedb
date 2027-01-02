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

#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class Sites {
 public:
  void Clear() noexcept {
    _points.clear();
    _zs.clear();
  }

  void Read(const PlaneShape& shape, std::span<const Run> runs);
  void DropNear(double tolerance);

  std::span<const Point> Points() const noexcept { return _points; }
  const Point& At(uint32_t site) const noexcept { return _points[site]; }
  double ZAt(uint32_t site) const noexcept { return _zs[site]; }
  std::span<const double> Zs() const noexcept { return _zs; }

 private:
  std::vector<Point> _points;
  std::vector<double> _zs;
};

}  // namespace irs::geo
