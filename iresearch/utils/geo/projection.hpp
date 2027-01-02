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

#include <cstddef>
#include <memory>
#include <vector>

#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo {

class Projection {
 public:
  static std::shared_ptr<const Projection> Make(const ProjectionSpec& spec);

  virtual ~Projection() = default;

  virtual void FromLonLat(double* xs, double* ys, double* zs,
                          size_t count) const noexcept = 0;
  virtual void ToLonLat(double* xs, double* ys, double* zs,
                        size_t count) const noexcept = 0;
};

class Reprojection {
 public:
  Reprojection(const ProjectionSpec& from, const ProjectionSpec& to);

  void Apply(double* xs, double* ys, double* zs, size_t count) const noexcept;

 private:
  struct Corners;

  struct Side {
    Side(const Datum& datum, const Area& used, bool is_backwards);

    void Change(Corners& corners, bool moves_heights) const noexcept;
    void Move(Corners& corners, size_t begin, size_t count,
              const DatumShift* shift, bool moves_heights) const noexcept;

    template<typename Contains>
    const DatumShift* ShiftOf(Contains&& contains,
                              bool is_served) const noexcept;

    double radius;
    double e2;
    std::vector<DatumShift> shifts;
    bool is_backwards;
    bool holds_everywhere = false;
  };

  void ChangeDatum(double* xs, double* ys, double* zs,
                   size_t count) const noexcept;

  std::shared_ptr<const Projection> _from;
  std::shared_ptr<const Projection> _to;
  Area _from_area;
  Area _to_area;
  Side _before;
  Side _after;
  bool _changes_datum;
  bool _changes_height;
};

}  // namespace irs::geo
