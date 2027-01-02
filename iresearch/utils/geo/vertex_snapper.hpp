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
#include <cstdint>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

class VertexSnapper {
 public:
  void Read(const GeometryRow& reference);
  bool HasTargets() const noexcept { return !_targets.empty(); }

  void Snap(const GeometryRow& row, double tolerance, ShapeWriter& writer);

 private:
  struct TargetSink;
  struct PartSink;

  struct Piece {
    void Add(const Columns::Values& vertex) {
      vertices.push_back(vertex);
      box.Add(Point{vertex[0], vertex[1]});
    }

    Box box = Box::Nothing();
    std::vector<Columns::Values> vertices;
  };

  struct Place {
    bool operator==(const Place&) const = default;

    size_t piece = 0;
    size_t at = 0;
  };

  struct ByEast {
    double x;
    uint32_t target;
  };

  void SnapPoints(const Vertices& points, ShapeWriter& writer);
  void SnapLine(const Vertices& line, ShapeWriter& writer);

  void Cut(const Vertices& line);
  void MoveNearestVertex(const Columns::Values& target);
  void BendNearestEdge(const Columns::Values& target);
  void Insert(const Columns::Values& target, const Place& edge);
  void Put(const Place& place, const Columns::Values& vertex);
  void Replace(const Place& place, const Columns::Values& vertex);
  void MoveTo(const Columns::Values& target,
              Columns::Values& vertex) const noexcept;

  bool MayReach(const Point& target) const noexcept;
  double ReachOf(const Point& target) const noexcept;
  Place LastVertex() const noexcept {
    return {_pieces.size() - 1, _pieces.back().vertices.size() - 1};
  }
  const Columns::Values& At(const Place& place) const noexcept {
    return _pieces[place.piece].vertices[place.at];
  }

  containers::FlatHashSet<Point> _known;
  std::vector<Columns::Values> _targets;
  std::vector<ByEast> _by_east;
  bool _targets_have_z = false;

  double _tolerance = 0;
  std::vector<Piece> _pieces;
  size_t _piece_size = 0;
  Box _box = Box::Nothing();
  Point _on_line{};
  bool _is_closed = false;
  Columns _snapped;
};

}  // namespace irs::geo
