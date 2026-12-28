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

#include <vector>

#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/circles.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class Reach {
 public:
  bool Covers(const PlaneShape& from, const PlaneShape& shape, double distance);

 private:
  struct Span {
    double first;
    double last;
  };

  bool CoversEdge(const PlaneShape& from, const Point& start, const Point& end,
                  double distance);
  bool CoversInside(const PlaneShape& from, const PlaneShape& shape,
                    double distance);

  std::vector<EdgeTree::Node> _open;
  std::vector<Span> _spans;
  Buffer _buffer;
  Circles _circles;
};

}  // namespace irs::geo
