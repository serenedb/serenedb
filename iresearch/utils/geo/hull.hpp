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

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

struct HullVertex {
  Point at;
  double z;
};

class ConvexHull {
 public:
  std::span<const HullVertex> Compute(const PlaneShape& shape);

 private:
  struct Candidate {
    Point at;
    uint32_t vertex;
  };

  void CollectOutside(const PlaneShape& shape);

  std::vector<Candidate> _candidates;
  std::vector<HullVertex> _hull;
};

duckdb::string_t WriteHull(std::span<const HullVertex> hull, bool has_z,
                           ShapeWriter& writer);

}  // namespace irs::geo
