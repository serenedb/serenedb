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
#include <limits>
#include <vector>

#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

struct Nearest {
  bool IsNothing() const noexcept { return std::isinf(distance); }

  double distance = std::numeric_limits<double>::infinity();
  Point left{};
  Point right{};
};

[[noreturn]] void ThrowNegativeDistance();

class PlaneDistance {
 public:
  Nearest Between(const PlaneShape& left, const PlaneShape& right) {
    return Search(left, right, 0);
  }

  bool Within(const PlaneShape& left, const PlaneShape& right,
              double distance) {
    return Search(left, right, distance).distance <= distance;
  }

  static Nearest Farthest(const PlaneShape& left, const PlaneShape& right);

 private:
  struct Pair {
    double bound;
    EdgeTree::Node left;
    EdgeTree::Node right;
  };

  Nearest Search(const PlaneShape& left, const PlaneShape& right,
                 double enough);

  std::vector<Pair> _pairs;
};

}  // namespace irs::geo
