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

#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

class Normalizer {
 public:
  Normalizer() : _part_writer{_heap} {}

  duckdb::string_t Normalize(const GeometryRow& row, ShapeWriter& writer);

 private:
  duckdb::string_t PartOf(const Member& member);
  void Write(const GeometryTree::Node& node, ShapeWriter& writer);
  void WriteLine(const Vertices& line, ShapeWriter& writer);
  void WritePolygon(const GeometryTree::Node& node, ShapeWriter& writer);

  GeometryTree _tree;
  duckdb::StringHeap _heap;
  ShapeWriter _part_writer;
  std::vector<Columns> _rings;
};

}  // namespace irs::geo
