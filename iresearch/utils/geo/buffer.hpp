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
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/offset_curves.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/validity.hpp"

namespace irs::geo {

class Buffer {
 public:
  void Compute(const PlaneShape& shape, double distance,
               const BufferStyle& style, PlaneResult& result);

 private:
  struct CurveSet {
    void Clear() {
      lines.Clear(/*has_z=*/false);
      elements.clear();
    }
    void EndElement() {
      elements.push_back(static_cast<uint32_t>(lines.Lines().size()));
    }

    LineSet lines;
    std::vector<uint32_t> elements;
  };

  void AddRun(const PlaneShape& shape, uint32_t run);
  void AddRingOf(const Line& curve, PlaneResult& result) const;
  void AddPoint(const Point& point);
  void AddLine();
  void AddOpenLine();
  void AddFarLine(std::span<const Point> line);
  void AddLineSide(bool is_ring);
  void AddStripsOnBothSides(std::span<const Point> line);
  void AddStrips(std::span<const Point> line, CurveSet& into);
  void AddRing(bool is_hole);
  void AddRingSide(double distance, bool on_left, int32_t area_on_right);
  void AddCurve(std::span<const Point> curve, int32_t area_on_right);

  double _distance = 0;
  BufferStyle _style;
  std::vector<Point> _line;
  std::vector<Point> _reversed;
  std::vector<Point> _path;
  std::vector<uint32_t> _kept;
  OffsetCurves _offset;
  CurveSet _curves;
  CurveSet _strips;
  Dissolver _dissolver;
  Validity _validity;
  PlaneShape _areas;
  PlaneResult _side;
};

}  // namespace irs::geo
