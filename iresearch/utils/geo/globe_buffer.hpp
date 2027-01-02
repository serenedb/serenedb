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

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/projection.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {

class GlobeBuffer {
 public:
  explicit GlobeBuffer(std::string_view function)
    : _function{function}, _overlay{function} {}

  duckdb::string_t Compute(const GeometryRow& row, double radius,
                           const BufferStyle& style, const Spheroid& spheroid,
                           ShapeWriter& writer);

 private:
  class Plane {
   public:
    Plane(const Spheroid& spheroid, const Point& center);

    void Draw(std::vector<Point>& places) const;
    void Lift(std::vector<Point>& places) const;

   private:
    std::shared_ptr<const Projection> _projection;
  };

  template<typename Sink, typename Then>
  void AroundPoint(const Point& center, Sink& sink, Then then);
  void Small(const Point& center, double reach, ShapeWriter& writer);
  void Large(const Point& center, ShapeWriter& writer);
  void WriteLifted(const Plane& plane, double step, ShapeWriter& writer);

  void Split(const Run& run, double step);
  void DrawRun(const Plane& plane, const Run& run, double step);
  void AddArea(const Plane& plane, std::span<const Run> rings,
               PlaneShape& into);
  void AddBand(const Plane& plane, const Run& run, PlaneShape& into);
  void AddPiece(const Plane& plane, std::span<const Point> line,
                const BufferStyle& style, PlaneShape& into);
  void Compute(const PlaneShape& shape, double radius,
               const BufferStyle& style);
  double Straight(double reach) const noexcept;
  double InPlane(double radius) const noexcept;
  bool Grows(Role role) const noexcept;

  std::string_view _function;
  const Spheroid* _spheroid = nullptr;
  double _radius = 0;
  BufferStyle _style;
  GlobeShape _shape;
  Buffer _buffer;
  Overlay _overlay;
  PlaneResult _result;
  PlaneShape _plane;
  PlaneShape _bodies;
  PlaneShape _bands;
  PlaneShape _cuts;
  std::vector<Point> _line;
  std::vector<Point> _places;
};

}  // namespace irs::geo
