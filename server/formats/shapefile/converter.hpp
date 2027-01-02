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
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "server/formats/shapefile/files.hpp"

namespace irs::shapefile {

class ShapeConverter {
 public:
  explicit ShapeConverter(geo::ShapeWriter& writer) noexcept
    : _writer{writer} {}

  duckdb::string_t Convert(const Shape& shape);

 private:
  struct Ring {
    uint32_t first;
    uint32_t size;
    uint32_t shell;
    double area;
    geo::Box box;
  };

  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  static duckdb::VertexType AxesOf(const Shape& shape) noexcept;

  void AddPoints(const Shape& shape, duckdb::VertexType axes, uint32_t first,
                 uint32_t count);
  void AddLines(const Shape& shape, duckdb::VertexType axes);
  void AddAreas(const Shape& shape, duckdb::VertexType axes);

  void FindRings(const Shape& shape);
  void Measure(Ring& ring) const noexcept;
  bool Holds(const Ring& outer, const Ring& inner) const noexcept;
  template<typename IsCandidate>
  void PlantTree(IsCandidate&& is_candidate);
  template<typename IsCandidate>
  uint32_t SmallestAround(const Ring& ring, IsCandidate&& is_candidate);
  bool IsLarger(uint32_t ring, uint32_t other) const noexcept;
  void PlaceHoles();

  geo::ShapeWriter& _writer;
  geo::Columns _columns;
  std::vector<Ring> _rings;
  std::vector<uint32_t> _order;
  std::vector<uint32_t> _ends;
  geo::EdgeTree _tree;
  std::vector<geo::EdgeTree::Node> _open;
  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
};

}  // namespace irs::shapefile
