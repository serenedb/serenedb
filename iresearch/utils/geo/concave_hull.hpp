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
#include <string_view>
#include <vector>

#include "iresearch/utils/geo/outline.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/triangulation.hpp"

namespace irs::geo {

class ConcaveHull {
 public:
  explicit ConcaveHull(std::string_view function) noexcept
    : _function{function} {}

  bool AroundPoints(const PlaneShape& shape, double ratio, bool allows_holes,
                    PlaneResult& result);

  bool AroundAreas(const PlaneShape& areas, double ratio, bool allows_holes,
                   PlaneResult& result);

 private:
  struct Candidate {
    double size;
    double area;
    uint32_t triangle;
  };

  static bool IsSmaller(const Candidate& left,
                        const Candidate& right) noexcept {
    return left.size != right.size   ? left.size < right.size
           : left.area != right.area ? left.area < right.area
                                     : left.triangle > right.triangle;
  }

  struct Lengths {
    void Add(double length) noexcept;
    double At(double ratio) const noexcept;

    double least;
    double most;
  };

  double LengthOf(uint32_t half) const noexcept;
  double AreaOf(uint32_t triangle) const noexcept;
  double LongestOf(uint32_t triangle) const noexcept;
  bool IsRemoved(uint32_t half) const noexcept {
    return _removed[half / 3] != 0;
  }
  bool IsOnBorder(uint32_t half) const noexcept {
    return _on_border[_mesh.From(half)] != 0;
  }

  void Offer(uint32_t triangle);
  void Remove(uint32_t triangle);
  void Shrink(double target);
  void OpenHoles(double target);
  void WriteOutline(bool has_z, PlaneResult& result);

  static bool IsCovered(int32_t depth) noexcept {
    return (depth & (kHole - 1)) > depth / kHole;
  }
  void FixRings(const PlaneShape& areas);
  bool IsLongGap(uint32_t half, double target) const noexcept;
  void Flood(double target);
  bool IsInsideGap(uint32_t triangle) const noexcept;
  void OpenGaps(double target);

  static constexpr int32_t kShell = 1;
  static constexpr int32_t kHole = 1 << 16;

  std::string_view _function;
  Sites _sites;
  Triangulation _mesh;
  std::vector<uint8_t> _removed;
  std::vector<uint8_t> _on_border;
  std::vector<Candidate> _queue;
  std::vector<Candidate> _seeds;
  std::vector<int32_t> _depths;
  std::vector<uint32_t> _open;
  std::vector<uint8_t> _is_in;
  Outline _outline;
};

}  // namespace irs::geo
