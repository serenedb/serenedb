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

#include <string_view>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

class GlobeOverlay {
 public:
  explicit GlobeOverlay(std::string_view function)
    : _function{function}, _overlay{function} {}

  duckdb::string_t Intersect(const GeometryRow& left, const GeometryRow& right,
                             ShapeWriter& writer);

 private:
  std::string_view _function;
  Overlay _overlay;
  GlobeShape _left;
  GlobeShape _right;
  ShapeLayers _left_drawing;
  ShapeLayers _right_drawing;
};

}  // namespace irs::geo
