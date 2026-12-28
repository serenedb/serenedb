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
#include <optional>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/space_distance.hpp"

namespace irs::geo {

class Median {
 public:
  void Read(const GeometryRow& row);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  duckdb::string_t Compute(std::optional<double> tolerance, int32_t iterations,
                           bool strict, ShapeWriter& writer) const;

 private:
  struct Place {
    SpacePoint at;
    double weight;
  };

  struct Pull {
    SpacePoint Weighted(const SpacePoint& at) const noexcept;
    SpacePoint Newton(const SpacePoint& at, bool has_z) const noexcept;
    bool Holds() const noexcept { return force.Length() <= own_weight; }

    SpacePoint sum;
    SpacePoint force;
    SpacePoint squares;
    SpacePoint products;
    double shares;
    double own_weight;
    double total;
  };

  Pull PullAt(const SpacePoint& at) const noexcept;
  std::optional<SpacePoint> PlaceThatHolds(const SpacePoint& near) const;

  std::vector<Place> _places;
  bool _has_z = false;
};

}  // namespace irs::geo
