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
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/dissolve.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/graph_parts.hpp"
#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/line_merger.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/polygonizer.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/validity.hpp"

namespace irs::geo {

enum class RepairMethod : uint8_t {
  Linework,
  Structure,
};

class MakeValid {
 public:
  explicit MakeValid(ShapeWriter& writer) : _writer{writer} {}

  duckdb::string_t Compute(const GeometryRow& row, RepairMethod method,
                           bool keeps_collapsed);

 private:
  void Repair(duckdb::GeometryShape shape);
  void AddPoints();
  void AddLines();
  void AddAreasOfLines();
  bool FillByWalks(const Noding& noding);
  void AddAreasOfRings();
  void Write(duckdb::GeometryShape shape);

  ShapeWriter& _writer;
  Validity _validity;
  PlaneShape _shape{Heights::Keep, UnknownCorners::Span};
  RepairMethod _method = RepairMethod::Linework;
  bool _keeps_collapsed = false;
  PlaneResult _result;

  LineSet _lines;
  LineSet _pieces;
  Noder _noder;
  LineGraph _graph;
  GraphParts _parts;
  FaceWalks _walks;
  RingBuilder _rings;
  LineMerger _merger;
  std::vector<uint8_t> _in_area;
  std::vector<uint32_t> _distances;
  std::vector<uint32_t> _queue;

  Overlay _overlay{"ST_MakeValid"};
  Dissolver _dissolver;
};

}  // namespace irs::geo
